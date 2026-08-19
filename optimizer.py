"""
Xpedit - Motor de Optimización de Rutas
Solvers: PyVRP (principal, 0.22% gap) > VROOM (fallback rápido) > OR-Tools (fallback final)
Incluye: ETA, clustering por zonas, asignación inteligente, multi-vehicle
"""

import logging
import math
from collections import defaultdict
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

from ortools.constraint_solver import pywrapcp, routing_enums_pb2

logger = logging.getLogger("xpedit")

# Optional solvers - graceful fallback if not installed
try:
    import vroom
    HAS_VROOM = True
    logger.info("VROOM solver loaded successfully")
except Exception as e:
    HAS_VROOM = False
    # INFO en vez de WARNING (22 may 2026): VROOM no se instala local sin C++.
    # En prod siempre está. OR-Tools cubre fallback si faltase.
    logger.info(f"VROOM solver unavailable (local dev expected): {e}")

try:
    import pyvrp  # noqa: F401
    from pyvrp import Model as PyVRPModel
    from pyvrp.stop import MaxRuntime
    HAS_PYVRP = True
    logger.info("PyVRP solver loaded successfully")
except Exception as e:
    HAS_PYVRP = False
    # INFO en vez de WARNING (22 may 2026): PyVRP requiere C++ build local.
    # En prod siempre está. Fallback a VROOM/OR-Tools.
    logger.info(f"PyVRP solver unavailable (local dev expected): {e}")


def haversine_distance(coord1: Tuple[float, float], coord2: Tuple[float, float]) -> int:
    """
    Calcula la distancia en metros entre dos coordenadas GPS.
    Fórmula de Haversine para distancia en esfera.
    """
    lat1, lon1 = coord1
    lat2, lon2 = coord2

    R = 6371000  # Radio de la Tierra en metros

    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lon2 - lon1)

    a = math.sin(delta_phi / 2) ** 2 + \
        math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda / 2) ** 2
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))

    return int(R * c)


def create_distance_matrix(locations: List[Dict[str, float]]) -> List[List[int]]:
    """
    Crea una matriz de distancias entre todas las ubicaciones.
    locations: Lista de dicts con 'lat' y 'lng'
    """
    n = len(locations)
    matrix = [[0] * n for _ in range(n)]

    for i in range(n):
        for j in range(n):
            if i != j:
                coord1 = (locations[i]['lat'], locations[i]['lng'])
                coord2 = (locations[j]['lat'], locations[j]['lng'])
                matrix[i][j] = haversine_distance(coord1, coord2)

    return matrix


def _parse_time_to_minutes(time_str: Optional[str]) -> Optional[int]:
    """Convierte '09:00' a minutos desde medianoche (540). '25:99' u otros
    valores fuera de rango devuelven None (antes 1599 → llegaba al solver)."""
    if not time_str:
        return None
    try:
        parts = time_str.split(':')
        hours, minutes = int(parts[0]), int(parts[1])
        if not (0 <= hours <= 23 and 0 <= minutes <= 59):
            return None
        return hours * 60 + minutes
    except (ValueError, IndexError):
        return None


def _sanitize_time_windows(locations: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    (O5) Normaliza ventanas horarias inválidas (inicio >= fin).

    Una ventana invertida (p.ej. "17:00"-"09:00") deja a OR-Tools/PyVRP/VROOM
    INFACTIBLES y, en silencio, se acababa descartando la restricción horaria de
    TODAS las paradas (OR-Tools reintenta sin ninguna ventana). En vez de penalizar
    a todas por el dato malo de una sola, dejamos ESA parada sin ventana (cualquier
    hora) y conservamos las ventanas válidas del resto. Se registra en el log para
    que el descarte no sea silencioso. Devuelve una copia (no muta el input).
    Coste 0 (sin llamadas externas).
    """
    sanitized: List[Dict[str, Any]] = []
    dropped: List[Any] = []
    for idx, loc in enumerate(locations):
        tw_start = _parse_time_to_minutes(loc.get('time_window_start'))
        tw_end = _parse_time_to_minutes(loc.get('time_window_end'))
        if tw_start is not None and tw_end is not None and tw_start >= tw_end:
            clean = {k: v for k, v in loc.items() if k not in ('time_window_start', 'time_window_end')}
            sanitized.append(clean)
            dropped.append(loc.get('id', idx))
        else:
            sanitized.append(loc)
    if dropped:
        logger.warning(
            f"Ventanas horarias inválidas (inicio >= fin) ignoradas en {len(dropped)} parada(s): {dropped}. "
            f"Se optimiza sin ventana para esas paradas; el resto conserva la suya."
        )
    return sanitized


def _greedy_nearest_neighbor(
    locations: List[Dict[str, Any]],
    depot_index: int,
    distance_matrix: List[List[int]],
) -> Dict[str, Any]:
    """
    (O7) Fallback GARANTIZADO: orden vecino-más-cercano desde el depósito.

    Cuando TODOS los solvers fallan (PyVRP/VROOM/OR-Tools), antes se devolvía
    success:false sin ruta usable y el cliente la descartaba → el conductor se
    quedaba SIN NADA. Esto siempre produce una permutación válida con la matriz
    YA calculada (0 llamadas a API). No es óptimo, pero el conductor nunca se
    queda tirado.
    """
    n = len(locations)
    visited = [False] * n
    visited[depot_index] = True
    order = [depot_index]
    current = depot_index
    total_distance = 0
    for _ in range(n - 1):
        nearest = -1
        nearest_d: Optional[int] = None
        for j in range(n):
            if visited[j]:
                continue
            d = distance_matrix[current][j]
            if nearest_d is None or d < nearest_d:
                nearest_d = d
                nearest = j
        if nearest < 0:
            break
        visited[nearest] = True
        order.append(nearest)
        total_distance += nearest_d or 0
        current = nearest
    route = [locations[i] for i in order]
    return {
        "success": True,
        "route": route,
        "total_distance_meters": total_distance,
        "total_distance_km": round(total_distance / 1000, 2),
        "num_stops": len(route),
        "solver": "fallback-greedy",
        "degraded": True,
        "warning": "Los optimizadores no encontraron solución; orden aproximado (vecino más cercano) para no dejar la ruta sin paradas.",
        "message": f"Ruta aproximada (fallback): {len(route)} paradas, {round(total_distance / 1000, 2)} km",
    }


def optimize_route(
    locations: List[Dict[str, Any]],
    depot_index: int = 0,
    num_vehicles: int = 1,
    avg_speed_kmh: float = 30.0,
    stop_time_minutes: float = 5.0,
    distance_matrix: Optional[List[List[int]]] = None,
    duration_matrix: Optional[List[List[int]]] = None,
) -> Dict[str, Any]:
    """
    Optimiza la ruta para visitar todas las ubicaciones.
    Soporta ventanas horarias (time_window_start, time_window_end) en cada parada.

    Args:
        locations: Lista de paradas con 'lat', 'lng', y opcionalmente 'id', 'address',
                   'time_window_start' ("HH:MM"), 'time_window_end' ("HH:MM")
        depot_index: Índice del punto de inicio (default: primera ubicación)
        num_vehicles: Número de vehículos/conductores
        avg_speed_kmh: Velocidad promedio para calcular tiempos
        stop_time_minutes: Tiempo de servicio por parada

    Returns:
        Dict con la ruta optimizada y métricas
    """
    if len(locations) < 2:
        return {
            "success": True,
            "route": locations,
            "total_distance_meters": 0,
            "total_distance_km": 0,
            "message": "Solo hay una parada, no hay nada que optimizar"
        }

    # Validar depot_index
    if depot_index < 0 or depot_index >= len(locations):
        depot_index = 0

    # (O5) Normalizar ventanas inválidas antes de construir el modelo.
    locations = _sanitize_time_windows(locations)

    if distance_matrix is None:
        distance_matrix = create_distance_matrix(locations)

    # Comprobar si hay ventanas horarias
    has_time_windows = any(
        loc.get('time_window_start') or loc.get('time_window_end')
        for loc in locations
    )

    # Crear el modelo de routing
    manager = pywrapcp.RoutingIndexManager(
        len(locations),  # número de nodos
        num_vehicles,    # número de vehículos
        depot_index      # índice del depósito/inicio
    )

    routing = pywrapcp.RoutingModel(manager)

    # Use road distance matrix as cost (minimize km by road)
    # OSRM distance matrix is asymmetric → handles one-way streets
    cost_matrix = distance_matrix

    def distance_callback(from_index, to_index):
        from_node = manager.IndexToNode(from_index)
        to_node = manager.IndexToNode(to_index)
        return cost_matrix[from_node][to_node]

    transit_callback_index = routing.RegisterTransitCallback(distance_callback)
    routing.SetArcCostEvaluatorOfAllVehicles(transit_callback_index)

    # Si hay ventanas horarias, añadir dimensión de tiempo
    if has_time_windows:
        # Crear callback de tiempo (minutos de viaje entre nodos)
        def time_callback(from_index, to_index):
            from_node = manager.IndexToNode(from_index)
            to_node = manager.IndexToNode(to_index)
            if duration_matrix is not None:
                # OSRM durations are in seconds → convert to minutes
                travel_time_min = int(duration_matrix[from_node][to_node] / 60)
            else:
                distance_m = distance_matrix[from_node][to_node]
                travel_time_min = int((distance_m / 1000 / avg_speed_kmh) * 60)
            return travel_time_min + int(stop_time_minutes)

        time_callback_index = routing.RegisterTransitCallback(time_callback)

        # Dimensión de tiempo: max 24 horas (1440 minutos)
        routing.AddDimension(
            time_callback_index,
            60,    # max espera (slack) en minutos - esperar hasta 60 min
            1440,  # max tiempo total (24h)
            False, # no forzar start a cero
            'Time'
        )

        time_dimension = routing.GetDimensionOrDie('Time')

        # Hora actual en minutos desde medianoche
        now = datetime.now()
        current_time_minutes = now.hour * 60 + now.minute

        # Aplicar ventanas horarias a cada nodo
        for i, loc in enumerate(locations):
            index = manager.NodeToIndex(i)
            tw_start = _parse_time_to_minutes(loc.get('time_window_start'))
            tw_end = _parse_time_to_minutes(loc.get('time_window_end'))

            if i == depot_index:
                # Depot: empezar ahora (con 5 min de margen)
                time_dimension.CumulVar(index).SetRange(
                    current_time_minutes, current_time_minutes + 5
                )
            elif tw_start is not None and tw_end is not None:
                # Parada con ventana horaria
                time_dimension.CumulVar(index).SetRange(tw_start, tw_end)
            else:
                # Sin ventana: cualquier hora del día
                time_dimension.CumulVar(index).SetRange(
                    current_time_minutes, 1440
                )

    # Configurar parámetros de búsqueda
    search_parameters = pywrapcp.DefaultRoutingSearchParameters()
    search_parameters.first_solution_strategy = (
        routing_enums_pb2.FirstSolutionStrategy.PATH_CHEAPEST_ARC
    )
    search_parameters.local_search_metaheuristic = (
        routing_enums_pb2.LocalSearchMetaheuristic.GUIDED_LOCAL_SEARCH
    )
    # Tiempo adaptativo: 2s para <20 paradas, 5s para <50, 10s para más
    if len(locations) < 20:
        search_parameters.time_limit.seconds = 2
    elif len(locations) < 50:
        search_parameters.time_limit.seconds = 5
    else:
        search_parameters.time_limit.seconds = 10

    # Resolver
    solution = routing.SolveWithParameters(search_parameters)

    if not solution:
        # Si falla con time windows, reintentar sin ellas (copia para no mutar input)
        if has_time_windows:
            locations_copy = [
                {k: v for k, v in loc.items() if k not in ('time_window_start', 'time_window_end')}
                for loc in locations
            ]
            result = optimize_route(locations_copy, depot_index, num_vehicles)
            result['warning'] = 'No se pudo respetar todas las ventanas horarias. Ruta optimizada sin restricciones horarias.'
            return result
        # (O7) Ni con ni sin ventanas hubo solución → fallback garantizado
        # (vecino más cercano) para no devolver una ruta vacía/descartable.
        logger.warning("OR-Tools no encontró solución; usando fallback vecino-más-cercano")
        return _greedy_nearest_neighbor(locations, depot_index, distance_matrix)

    # Extraer la ruta optimizada
    optimized_route = []
    total_distance = 0
    index = routing.Start(0)

    while not routing.IsEnd(index):
        node = manager.IndexToNode(index)
        optimized_route.append(locations[node])
        previous_index = index
        index = solution.Value(routing.NextVar(index))
        total_distance += routing.GetArcCostForVehicle(previous_index, index, 0)

    return {
        "success": True,
        "route": optimized_route,
        "total_distance_meters": total_distance,
        "total_distance_km": round(total_distance / 1000, 2),
        "num_stops": len(optimized_route),
        "has_time_windows": has_time_windows,
        "message": f"Ruta optimizada: {len(optimized_route)} paradas, {round(total_distance/1000, 2)} km"
    }


# ============================================================
# VROOM SOLVER (ultrarrápido, <500ms)
# ============================================================

def solve_with_vroom(
    locations: List[Dict[str, Any]],
    depot_index: int = 0,
    distance_matrix: Optional[List[List[int]]] = None,
    duration_matrix: Optional[List[List[int]]] = None,
) -> Dict[str, Any]:
    """
    Resuelve TSP/VRP usando VROOM (pyvroom).
    Ideal para <=25 paradas por su velocidad (<500ms).
    """
    if not HAS_VROOM:
        return {"success": False, "error": "VROOM not available"}

    locations = _sanitize_time_windows(locations)  # (O5) ventanas inválidas → sin ventana
    n = len(locations)
    if n < 2:
        return {
            "success": True, "route": locations,
            "total_distance_meters": 0, "total_distance_km": 0,
            "solver": "vroom",
            "message": "Solo hay una parada, no hay nada que optimizar"
        }

    if distance_matrix is None:
        distance_matrix = create_distance_matrix(locations)

    # Create VROOM problem instance
    problem = vroom.Input()

    # Set matrices — optimize on road distance (km), not travel time
    problem.set_durations_matrix(profile="car", matrix_input=distance_matrix)
    problem.set_distances_matrix(profile="car", matrix_input=distance_matrix)

    # Add vehicle starting and ending at depot
    problem.add_vehicle([
        vroom.Vehicle(id=0, start=depot_index, end=depot_index, profile="car")
    ])

    # Add jobs (all stops except depot)
    jobs = []
    for i in range(n):
        if i == depot_index:
            continue
        tw_start = _parse_time_to_minutes(locations[i].get('time_window_start'))
        tw_end = _parse_time_to_minutes(locations[i].get('time_window_end'))
        if tw_start is not None and tw_end is not None:
            jobs.append(vroom.Job(id=i, location=i,
                                  time_windows=[vroom.TimeWindow(tw_start * 60, tw_end * 60)]))
        else:
            jobs.append(vroom.Job(id=i, location=i))
    problem.add_job(jobs)

    # Solve
    solution = problem.solve(exploration_level=5, nb_threads=4)

    if solution.summary.unassigned > 0:
        return {"success": False, "error": f"VROOM: {solution.summary.unassigned} paradas sin asignar"}

    # Extract route order from DataFrame
    # solution.routes is a pandas DataFrame with columns: vehicle_id, type, id, location_index, etc.
    routes_df = solution.routes
    job_rows = routes_df[routes_df["type"] == "job"]
    optimized_route = [locations[depot_index]]  # Start with depot for consistency with OR-Tools
    for _, row in job_rows.iterrows():
        job_id = int(row["id"])
        optimized_route.append(locations[job_id])

    total_distance = int(solution.summary.distance)

    return {
        "success": True,
        "route": optimized_route,
        "total_distance_meters": total_distance,
        "total_distance_km": round(total_distance / 1000, 2),
        "num_stops": len(optimized_route),
        "solver": "vroom",
        "has_time_windows": any(
            loc.get('time_window_start') or loc.get('time_window_end')
            for loc in locations
        ),
        "message": f"Ruta optimizada (VROOM): {len(optimized_route)} paradas, {round(total_distance/1000, 2)} km"
    }


# ============================================================
# PyVRP SOLVER (alta calidad, 0.22% gap)
# ============================================================

def solve_with_pyvrp(
    locations: List[Dict[str, Any]],
    depot_index: int = 0,
    distance_matrix: Optional[List[List[int]]] = None,
    duration_matrix: Optional[List[List[int]]] = None,
    time_limit_s: int = 10,
) -> Dict[str, Any]:
    """
    Resuelve TSP/VRP usando PyVRP.
    Alta calidad (0.22% gap), ideal para 25-500 paradas.
    """
    if not HAS_PYVRP:
        return {"success": False, "error": "PyVRP not available"}

    locations = _sanitize_time_windows(locations)  # (O5) ventanas inválidas → sin ventana
    n = len(locations)
    if n < 2:
        return {
            "success": True, "route": locations,
            "total_distance_meters": 0, "total_distance_km": 0,
            "solver": "pyvrp",
            "message": "Solo hay una parada, no hay nada que optimizar"
        }

    if distance_matrix is None:
        distance_matrix = create_distance_matrix(locations)

    # Build PyVRP model — optimize on road distance only
    model = PyVRPModel()

    # Position-based mapping: pyvrp_to_orig[pyvrp_idx] -> original location index
    # PyVRP locations order: [depot, client0, client1, ...] = order added
    pyvrp_to_orig = [depot_index]

    # Add depot
    depot_loc = locations[depot_index]
    model.add_depot(
        x=int(depot_loc['lng'] * 100000),
        y=int(depot_loc['lat'] * 100000),
    )

    # Add clients (all stops except depot)
    for i in range(n):
        if i == depot_index:
            continue
        loc = locations[i]
        kwargs = {
            "x": int(loc['lng'] * 100000),
            "y": int(loc['lat'] * 100000),
            "delivery": 1,
        }
        tw_start = _parse_time_to_minutes(loc.get('time_window_start'))
        tw_end = _parse_time_to_minutes(loc.get('time_window_end'))
        if tw_start is not None and tw_end is not None:
            kwargs["tw_early"] = tw_start
            kwargs["tw_late"] = tw_end
        model.add_client(**kwargs)
        pyvrp_to_orig.append(i)

    # Add vehicle type (single vehicle, enough capacity)
    model.add_vehicle_type(num_available=1, capacity=n)

    # Add edges between ALL location pairs
    # Use model.locations (returns objects in order: depot, then clients)
    # IMPORTANT (21 may 2026 fix): `duration` debe estar en MINUTOS para que cuadre
    # con tw_early/tw_late (que vienen de _parse_time_to_minutes). Antes pasábamos
    # `duration=dist` (metros) y PyVRP 0.13.x interpretaba esos metros como minutos,
    # haciendo que rutas de varios km parecieran tardar miles de minutos → infeasible
    # con cualquier time_window. Repro: 25 stops Madrid (1-3 km entre stops) + 1 TW
    # → siempre infeasible. Stops a 10-15m + misma TW → OK. Fix: usar duration_matrix
    # OSRM (segundos→minutos) si disponible, sino aproximar 40 km/h urbano.
    all_locs = list(model.locations)
    for i, frm in enumerate(all_locs):
        for j, to in enumerate(all_locs):
            dist = distance_matrix[pyvrp_to_orig[i]][pyvrp_to_orig[j]]
            if i == j:
                # Self-loop: PyVRP requiere distance=0 y duration=0
                dur_min = 0
            elif duration_matrix is not None:
                # OSRM duración viene en segundos → convertir a minutos
                dur_min = max(1, int(duration_matrix[pyvrp_to_orig[i]][pyvrp_to_orig[j]] / 60))
            else:
                # Fallback: estimar 40 km/h urbano = 1.5 min/km
                dur_min = max(1, int(dist / 1000 / 40 * 60))
            model.add_edge(frm, to, distance=dist, duration=dur_min)

    # Solve
    result = model.solve(stop=MaxRuntime(time_limit_s), display=False)

    if not result.is_feasible():
        return {"success": False, "error": "PyVRP no encontró solución factible"}

    # Extract route
    # route.visits() returns indices into model.locations
    optimized_route = [locations[depot_index]]  # Start with depot for consistency with OR-Tools
    for route in result.best.routes():
        for loc_idx in route.visits():
            orig_idx = pyvrp_to_orig[loc_idx]
            optimized_route.append(locations[orig_idx])

    total_distance = result.best.distance()

    return {
        "success": True,
        "route": optimized_route,
        "total_distance_meters": total_distance,
        "total_distance_km": round(total_distance / 1000, 2),
        "num_stops": len(optimized_route),
        "solver": "pyvrp",
        "has_time_windows": any(
            loc.get('time_window_start') or loc.get('time_window_end')
            for loc in locations
        ),
        "message": f"Ruta optimizada (PyVRP): {len(optimized_route)} paradas, {round(total_distance/1000, 2)} km"
    }


# ============================================================
# HYBRID OPTIMIZER (selección automática del mejor solver)
# ============================================================

def hybrid_optimize_route(
    locations: List[Dict[str, Any]],
    depot_index: int = 0,
    distance_matrix: Optional[List[List[int]]] = None,
    duration_matrix: Optional[List[List[int]]] = None,
    avg_speed_kmh: float = 30.0,
    stop_time_minutes: float = 5.0,
) -> Dict[str, Any]:
    """
    Optimizador híbrido: SIEMPRE usa el mejor solver disponible (PyVRP).

    Prioridad: PyVRP (mejor calidad, 0.22% gap) > VROOM > OR-Tools
    El usuario espera unos segundos más a cambio de la mejor ruta posible.

    Fallback chain: PyVRP → VROOM → OR-Tools
    Siempre retorna un resultado válido.
    """
    n = len(locations)

    if n < 2:
        return {
            "success": True, "route": locations,
            "total_distance_meters": 0, "total_distance_km": 0,
            "solver": "none", "num_stops": n,
            "message": "Solo hay una parada, no hay nada que optimizar"
        }

    # Validate depot_index
    if depot_index < 0 or depot_index >= n:
        depot_index = 0

    if distance_matrix is None:
        distance_matrix = create_distance_matrix(locations)

    # === PRIORITY 1: PyVRP (best quality) ===
    if HAS_PYVRP:
        try:
            # 19 ago 2026 (F1 rendimiento): escalera recortada ~30%. PyVRP llega a
            # <1% de gap en los primeros segundos para n<=100; los segundos extra
            # apenas mejoraban la ruta y el driver los pasa mirando el spinner
            # (el total percibido de /optimize = matriz OSRM + este solve).
            if n <= 15:
                time_limit = 3
            elif n <= 30:
                time_limit = 6
            elif n <= 50:
                time_limit = 9
            elif n <= 100:
                time_limit = 14
            elif n <= 200:
                time_limit = 20
            else:
                time_limit = 30

            logger.info(f"Hybrid optimizer: using PyVRP for {n} stops (time_limit={time_limit}s)")
            result = solve_with_pyvrp(
                locations=locations,
                depot_index=depot_index,
                distance_matrix=distance_matrix,
                duration_matrix=duration_matrix,
                time_limit_s=time_limit,
            )
            if result.get("success"):
                return result
            logger.warning(f"PyVRP failed: {result.get('error')}, falling back to VROOM")
        except Exception as e:
            logger.error(f"PyVRP crashed: {type(e).__name__}: {e}, falling back to VROOM")

    # === PRIORITY 2: VROOM (fast fallback) ===
    if HAS_VROOM:
        try:
            logger.info(f"Hybrid optimizer: using VROOM fallback for {n} stops")
            result = solve_with_vroom(
                locations=locations,
                depot_index=depot_index,
                distance_matrix=distance_matrix,
                duration_matrix=duration_matrix,
            )
            if result.get("success"):
                return result
            logger.warning(f"VROOM failed: {result.get('error')}, falling back to OR-Tools")
        except Exception as e:
            logger.error(f"VROOM crashed: {type(e).__name__}: {e}, falling back to OR-Tools")

    # === PRIORITY 3: OR-Tools (always available) ===
    try:
        logger.info(f"Hybrid optimizer: using OR-Tools fallback for {n} stops")
        result = optimize_route(
            locations=locations,
            depot_index=depot_index,
            distance_matrix=distance_matrix,
            duration_matrix=duration_matrix,
            avg_speed_kmh=avg_speed_kmh,
            stop_time_minutes=stop_time_minutes,
        )
        if result.get("success"):
            # optimize_route ya cae internamente a greedy si no hay solución (O7),
            # devolviendo solver="fallback-greedy"; solo etiquetamos "ortools" si
            # no vino marcado (solución real de OR-Tools).
            result.setdefault("solver", "ortools")
            return result
        logger.error(f"OR-Tools sin éxito: {result.get('error')}; usando fallback greedy")
    except Exception as e:
        logger.error(f"OR-Tools crashed: {type(e).__name__}: {e}; usando fallback greedy")

    # === PRIORITY 4: fallback GARANTIZADO (O7) — nunca dejar al conductor sin ruta ===
    return _greedy_nearest_neighbor(locations, depot_index, distance_matrix)


# ============================================================
# ETA Y TIEMPOS ESTIMADOS
# ============================================================

def calculate_eta(
    current_location: Tuple[float, float],
    destination: Tuple[float, float],
    avg_speed_kmh: float = 30.0,
    stop_time_minutes: float = 5.0
) -> Dict[str, Any]:
    """
    Calcula ETA considerando distancia, velocidad promedio y tiempo de parada.

    Args:
        current_location: (lat, lng) ubicación actual
        destination: (lat, lng) destino
        avg_speed_kmh: Velocidad promedio en km/h (default 30 para urbano)
        stop_time_minutes: Tiempo estimado en cada parada

    Returns:
        Dict con distance_km, travel_time_min, stop_time_min, eta
    """
    distance_m = haversine_distance(current_location, destination)
    distance_km = distance_m / 1000

    # Tiempo de viaje en minutos
    travel_time_min = (distance_km / avg_speed_kmh) * 60

    # ETA
    total_minutes = travel_time_min + stop_time_minutes
    eta = datetime.now() + timedelta(minutes=total_minutes)

    return {
        "distance_km": round(distance_km, 2),
        "travel_time_min": round(travel_time_min),
        "stop_time_min": stop_time_minutes,
        "total_time_min": round(total_minutes),
        "eta": eta.isoformat(),
        "eta_formatted": eta.strftime("%H:%M")
    }


def calculate_route_etas(
    route: List[Dict[str, Any]],
    start_location: Optional[Tuple[float, float]] = None,
    avg_speed_kmh: float = 30.0,
    stop_time_minutes: float = 5.0
) -> List[Dict[str, Any]]:
    """
    Calcula ETAs para todas las paradas de una ruta.

    Args:
        route: Lista de paradas con lat, lng
        start_location: Ubicación inicial (si None, usa primera parada)
        avg_speed_kmh: Velocidad promedio
        stop_time_minutes: Tiempo por parada

    Returns:
        Lista de paradas con ETAs añadidos
    """
    if not route:
        return []

    result = []
    current_time = datetime.now()
    current_pos = start_location or (route[0]['lat'], route[0]['lng'])

    for i, stop in enumerate(route):
        stop_pos = (stop['lat'], stop['lng'])

        # Calcular distancia y tiempo desde posición actual
        distance_m = haversine_distance(current_pos, stop_pos)
        distance_km = distance_m / 1000
        travel_time_min = (distance_km / avg_speed_kmh) * 60

        # Actualizar tiempo actual
        current_time += timedelta(minutes=travel_time_min)
        arrival_time = current_time

        # Añadir tiempo de parada
        current_time += timedelta(minutes=stop_time_minutes)

        # Añadir información al stop
        stop_with_eta = {
            **stop,
            "eta": arrival_time.isoformat(),
            "eta_formatted": arrival_time.strftime("%H:%M"),
            "distance_from_prev_km": round(distance_km, 2),
            "travel_time_from_prev_min": round(travel_time_min),
            "sequence": i + 1
        }
        result.append(stop_with_eta)

        # Actualizar posición actual
        current_pos = stop_pos

    return result


# ============================================================
# CLUSTERING POR ZONAS
# ============================================================

def cluster_stops_by_zone(
    stops: List[Dict[str, Any]],
    n_zones: Optional[int] = None,
    max_stops_per_zone: int = 15
) -> Dict[str, Any]:
    """
    Agrupa paradas en zonas geográficas usando K-means simplificado.

    Args:
        stops: Lista de paradas con lat, lng
        n_zones: Número de zonas (si None, se calcula automáticamente)
        max_stops_per_zone: Máximo de paradas por zona

    Returns:
        Dict con zones (lista de zonas con sus paradas)
    """
    if not stops:
        return {"zones": [], "num_zones": 0}

    if len(stops) <= max_stops_per_zone:
        # Una sola zona si hay pocas paradas
        center_lat = sum(s['lat'] for s in stops) / len(stops)
        center_lng = sum(s['lng'] for s in stops) / len(stops)
        return {
            "zones": [{
                "id": 0,
                "center": {"lat": center_lat, "lng": center_lng},
                "stops": stops,
                "num_stops": len(stops)
            }],
            "num_zones": 1
        }

    # Calcular número óptimo de zonas
    if n_zones is None:
        n_zones = max(2, len(stops) // max_stops_per_zone + 1)

    # K-means simplificado (sin sklearn para evitar dependencia)
    # Inicializar centroides con paradas espaciadas
    step = len(stops) // n_zones
    centroids = [
        (stops[i * step]['lat'], stops[i * step]['lng'])
        for i in range(n_zones)
    ]

    # Iterar para mejorar centroides
    for _ in range(10):  # 10 iteraciones
        # Asignar paradas al centroide más cercano
        clusters: Dict[int, List[Dict]] = defaultdict(list)
        for stop in stops:
            stop_pos = (stop['lat'], stop['lng'])
            distances = [
                haversine_distance(stop_pos, centroid)
                for centroid in centroids
            ]
            nearest = distances.index(min(distances))
            clusters[nearest].append(stop)

        # Recalcular centroides
        new_centroids = []
        for i in range(n_zones):
            if clusters[i]:
                avg_lat = sum(s['lat'] for s in clusters[i]) / len(clusters[i])
                avg_lng = sum(s['lng'] for s in clusters[i]) / len(clusters[i])
                new_centroids.append((avg_lat, avg_lng))
            else:
                new_centroids.append(centroids[i])
        centroids = new_centroids

    # Construir resultado final
    zones = []
    for i in range(n_zones):
        if clusters[i]:
            zones.append({
                "id": i,
                "center": {"lat": centroids[i][0], "lng": centroids[i][1]},
                "stops": clusters[i],
                "num_stops": len(clusters[i])
            })

    return {
        "zones": zones,
        "num_zones": len(zones)
    }


# ============================================================
# ASIGNACIÓN INTELIGENTE DE CONDUCTORES
# ============================================================

def calculate_driver_score(
    driver: Dict[str, Any],
    zone_center: Tuple[float, float],
    pending_routes: int,
    weights: Optional[Dict[str, float]] = None
) -> float:
    """
    Calcula un score de idoneidad para asignar un conductor a una zona.

    Args:
        driver: Dict con id, location (lat, lng), etc.
        zone_center: Centro de la zona
        pending_routes: Número de rutas pendientes del conductor
        weights: Pesos para cada factor

    Returns:
        Score (menor es mejor)
    """
    if weights is None:
        weights = {
            "distance": 0.6,  # 60% peso a la distancia
            "workload": 0.4,  # 40% peso a la carga de trabajo
        }

    score = 0.0

    # Factor distancia (km)
    if driver.get('location'):
        driver_pos = (driver['location']['lat'], driver['location']['lng'])
        distance_km = haversine_distance(driver_pos, zone_center) / 1000
        score += distance_km * weights.get("distance", 0.6)
    else:
        score += 50 * weights.get("distance", 0.6)  # Penalización si no hay ubicación

    # Factor carga de trabajo
    score += pending_routes * 5 * weights.get("workload", 0.4)

    return score


def assign_drivers_to_zones(
    zones: List[Dict[str, Any]],
    drivers: List[Dict[str, Any]],
    driver_routes: Dict[str, int]  # driver_id -> pending_routes
) -> Dict[str, Any]:
    """
    Asigna conductores a zonas de forma inteligente.

    Args:
        zones: Lista de zonas del clustering
        drivers: Lista de conductores disponibles
        driver_routes: Dict con rutas pendientes por conductor

    Returns:
        Dict con assignments (zone_id -> driver_id)
    """
    if not zones or not drivers:
        return {"assignments": {}, "unassigned_zones": [z['id'] for z in zones]}

    assignments = {}
    assigned_drivers = set()
    unassigned_zones = []

    for zone in zones:
        zone_center = (zone['center']['lat'], zone['center']['lng'])

        # Calcular scores para conductores no asignados
        scores = []
        for driver in drivers:
            if driver['id'] in assigned_drivers:
                continue

            pending = driver_routes.get(driver['id'], 0)
            score = calculate_driver_score(driver, zone_center, pending)
            scores.append((driver['id'], score))

        if scores:
            # Asignar conductor con mejor score (menor)
            scores.sort(key=lambda x: x[1])
            best_driver_id = scores[0][0]
            assignments[zone['id']] = best_driver_id
            assigned_drivers.add(best_driver_id)
        else:
            unassigned_zones.append(zone['id'])

    return {
        "assignments": assignments,
        "unassigned_zones": unassigned_zones,
        "assigned_drivers": list(assigned_drivers)
    }


# ============================================================
# OPTIMIZACIÓN MULTI-VEHÍCULO
# ============================================================

def optimize_multi_vehicle(
    locations: List[Dict[str, Any]],
    num_vehicles: int,
    depot_index: int = 0,
    max_distance_per_vehicle: Optional[int] = None,
    distance_matrix: Optional[List[List[int]]] = None,
) -> Dict[str, Any]:
    """
    Optimiza rutas para múltiples vehículos usando CVRP.

    Args:
        locations: Lista de paradas
        num_vehicles: Número de vehículos
        depot_index: Índice del depósito
        max_distance_per_vehicle: Límite de distancia por vehículo (metros)
        distance_matrix: Matriz de distancias pre-calculada (OSRM o Haversine)

    Returns:
        Dict con routes (lista de rutas, una por vehículo)
    """
    if len(locations) < 2:
        return {
            "success": True,
            "routes": [{"vehicle": 0, "route": locations, "distance_km": 0}],
            "total_distance_km": 0
        }

    # Validar depot_index
    if depot_index < 0 or depot_index >= len(locations):
        depot_index = 0

    # Usar matriz proporcionada o crear con Haversine
    if distance_matrix is None:
        distance_matrix = create_distance_matrix(locations)

    # Crear modelo
    manager = pywrapcp.RoutingIndexManager(
        len(locations),
        num_vehicles,
        depot_index
    )
    routing = pywrapcp.RoutingModel(manager)

    # Callback de distancia
    def distance_callback(from_index, to_index):
        from_node = manager.IndexToNode(from_index)
        to_node = manager.IndexToNode(to_index)
        return distance_matrix[from_node][to_node]

    transit_callback_index = routing.RegisterTransitCallback(distance_callback)
    routing.SetArcCostEvaluatorOfAllVehicles(transit_callback_index)

    # Añadir dimensión de distancia si hay límite
    if max_distance_per_vehicle:
        routing.AddDimension(
            transit_callback_index,
            0,  # slack
            max_distance_per_vehicle,
            True,  # start cumul to zero
            'Distance'
        )

    # Parámetros de búsqueda
    search_parameters = pywrapcp.DefaultRoutingSearchParameters()
    search_parameters.first_solution_strategy = (
        routing_enums_pb2.FirstSolutionStrategy.PATH_CHEAPEST_ARC
    )
    search_parameters.local_search_metaheuristic = (
        routing_enums_pb2.LocalSearchMetaheuristic.GUIDED_LOCAL_SEARCH
    )
    search_parameters.time_limit.seconds = 10

    # Resolver
    solution = routing.SolveWithParameters(search_parameters)

    if not solution:
        return {
            "success": False,
            "error": "No se encontró solución para multi-vehicle",
            "routes": []
        }

    # Extraer rutas por vehículo
    routes = []
    total_distance = 0

    for vehicle_id in range(num_vehicles):
        route = []
        vehicle_distance = 0
        index = routing.Start(vehicle_id)

        while not routing.IsEnd(index):
            node = manager.IndexToNode(index)
            if node != depot_index:  # No incluir depot en la ruta
                route.append(locations[node])
            previous_index = index
            index = solution.Value(routing.NextVar(index))
            vehicle_distance += routing.GetArcCostForVehicle(
                previous_index, index, vehicle_id
            )

        if route:  # Solo añadir si tiene paradas
            routes.append({
                "vehicle": vehicle_id,
                "route": route,
                "distance_km": round(vehicle_distance / 1000, 2),
                "num_stops": len(route)
            })
            total_distance += vehicle_distance

    return {
        "success": True,
        "routes": routes,
        "total_distance_km": round(total_distance / 1000, 2),
        "num_vehicles_used": len(routes)
    }


# Test rápido
if __name__ == "__main__":
    # Ejemplo: 5 paradas en Madrid
    test_locations = [
        {"id": 1, "address": "Puerta del Sol", "lat": 40.4168, "lng": -3.7038},
        {"id": 2, "address": "Plaza Mayor", "lat": 40.4155, "lng": -3.7074},
        {"id": 3, "address": "Retiro", "lat": 40.4153, "lng": -3.6845},
        {"id": 4, "address": "Gran Vía", "lat": 40.4203, "lng": -3.7016},
        {"id": 5, "address": "Atocha", "lat": 40.4065, "lng": -3.6895},
    ]

    result = optimize_route(test_locations)
    print("\n=== RESULTADO ===")
    print(f"Éxito: {result['success']}")
    print(f"Distancia total: {result['total_distance_km']} km")
    print("\nOrden óptimo:")
    for i, stop in enumerate(result['route'], 1):
        print(f"  {i}. {stop['address']}")
