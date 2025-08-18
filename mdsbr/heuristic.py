import numpy as np

def run_heuristic(data):
    """
    Constructs an initial feasible solution using a two-phase greedy heuristic.
    """

    # Phase 1: Stop Selection
    # Assign each student to one of their authorized stops.
    student_stop_assignment = _assign_students_to_stops(data)

    # Aggregate students per stop
    stop_student_map = {}
    for student, stop in student_stop_assignment.items():
        if stop not in stop_student_map:
            stop_student_map[stop] = []
        stop_student_map[stop].append(student)

    # Phase 2: Bus Assignment and Routing
    # Assign stops to buses and build routes.
    bus_routes, student_bus_assignment = _create_bus_routes(data, stop_student_map, student_stop_assignment)

    # Assemble solution object
    solution = {
        'student_assignments': {},
        'bus_routes': bus_routes,
        'buses_used': list(bus_routes.keys()),
    }

    for student_id, bus_id in student_bus_assignment.items():
        solution['student_assignments'][student_id] = {
            'bus': bus_id,
            'stop': student_stop_assignment[student_id]
        }

    return solution

def _assign_students_to_stops(data):
    """
    Phase 1: Assigns each student to a single stop greedily.
    """
    students = data['sets']['K']
    authorized_stops = data['parameters']['authorized_stops']

    unassigned_students = set(students)
    student_stop_assignment = {}

    # Create a mapping from stop to the list of students that can use it
    stop_potential_students = {w: [] for w in data['sets']['W']}
    for student in students:
        for stop in authorized_stops[student]:
            stop_potential_students[stop].append(student)

    while unassigned_students:
        # Find the stop that can serve the most unassigned students
        best_stop = None
        max_unassigned_count = -1

        for stop, potential_students in stop_potential_students.items():
            current_unassigned = [s for s in potential_students if s in unassigned_students]
            if len(current_unassigned) > max_unassigned_count:
                max_unassigned_count = len(current_unassigned)
                best_stop = stop

        if best_stop is None:
            # This should not happen if all students have authorized stops
            break

        # Assign students to this stop
        students_to_assign = [s for s in stop_potential_students[best_stop] if s in unassigned_students]
        for student in students_to_assign:
            student_stop_assignment[student] = best_stop
            unassigned_students.remove(student)

        # Remove assigned students from all potential lists
        for stop in stop_potential_students:
            stop_potential_students[stop] = [s for s in stop_potential_students[stop] if s in unassigned_students]

    return student_stop_assignment

def _create_bus_routes(data, stop_student_map, student_stop_assignment):
    """
    Phase 2: Creates bus routes to service the assigned stops.
    """
    buses = data['sets']['B']
    bus_capacities = data['parameters']['bus_capacities']
    bus_depot_map = data['parameters']['bus_depot_map']
    student_school_map = data['parameters']['student_school_map']
    node_map = data['parameters']['node_map']
    travel_times = np.array(data['parameters']['travel_times'])

    # Sort buses by capacity, descending
    sorted_buses = sorted(buses, key=lambda b: bus_capacities[b], reverse=True)

    unvisited_stops = set(stop_student_map.keys())
    bus_routes = {}
    student_bus_assignment = {}

    current_bus_idx = 0
    while unvisited_stops and current_bus_idx < len(sorted_buses):
        bus_id = sorted_buses[current_bus_idx]
        bus_capacity = bus_capacities[bus_id]
        depot_id = bus_depot_map[bus_id]

        route = [depot_id]
        current_load = 0
        current_location = depot_id

        route_students = []

        while unvisited_stops:
            # Find the nearest unvisited stop
            current_loc_idx = node_map[current_location]

            min_dist = float('inf')
            next_stop = None
            for stop in unvisited_stops:
                stop_idx = node_map[stop]
                dist = travel_times[current_loc_idx, stop_idx]
                if dist < min_dist:
                    min_dist = dist
                    next_stop = stop

            if next_stop is None:
                break

            # Check capacity
            students_at_next_stop = stop_student_map[next_stop]
            if current_load + len(students_at_next_stop) <= bus_capacity:
                # Add stop to route
                route.append(next_stop)
                current_load += len(students_at_next_stop)
                current_location = next_stop
                unvisited_stops.remove(next_stop)
                route_students.extend(students_at_next_stop)
            else:
                # Bus is full, move to next bus
                break

        # Add schools to the route
        if len(route) > 1: # If bus visited at least one stop
            schools_to_visit = set()
            for student_id in route_students:
                schools_to_visit.add(student_school_map[student_id])

            # For simplicity, just append them. A better heuristic could optimize school visit order.
            route.extend(list(schools_to_visit))

            bus_routes[bus_id] = route
            for student in route_students:
                student_bus_assignment[student] = bus_id

        current_bus_idx += 1

    return bus_routes, student_bus_assignment
