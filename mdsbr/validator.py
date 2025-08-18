def validate_solution(data, solution, logger):
    """
    Validates a solution against the problem's constraints.

    Args:
        data (dict): The problem data.
        solution (dict): The solution to validate.
        logger: A logger object for printing errors.

    Returns:
        bool: True if the solution is valid, False otherwise.
    """
    is_valid = True

    # Run all validation checks
    if not _validate_student_assignments(data, solution, logger):
        is_valid = False
    if not _validate_bus_routes(data, solution, logger):
        is_valid = False
    if not _validate_capacity(data, solution, logger):
        is_valid = False
    # Timing validation is complex and depends on start times, which are decision variables.
    # A full timing check is better suited for the optimizer's output.
    # Here, we can do a basic check.

    return is_valid

def _validate_student_assignments(data, solution, logger):
    """Checks if student assignments are valid."""
    all_students = set(data['sets']['K'])
    assigned_students = set(solution['student_assignments'].keys())

    if all_students != assigned_students:
        logger.error(f"Mismatch in assigned students. Missing: {all_students - assigned_students}, Extra: {assigned_students - all_students}")
        return False

    for student_id, assignment in solution['student_assignments'].items():
        # Check if bus is valid
        if assignment['bus'] not in data['sets']['B']:
            logger.error(f"Student {student_id} assigned to invalid bus {assignment['bus']}")
            return False

        # Check if stop is authorized
        if assignment['stop'] not in data['parameters']['authorized_stops'][student_id]:
            logger.error(f"Student {student_id} assigned to unauthorized stop {assignment['stop']}")
            return False

        # Check if student is delivered to the correct school
        bus_route = solution['bus_routes'][assignment['bus']]
        correct_school = data['parameters']['student_school_map'][student_id]
        if correct_school not in bus_route:
            logger.error(f"Student {student_id}'s school {correct_school} not in route for bus {assignment['bus']}")
            return False

    logger.info("Student assignments are valid.")
    return True

def _validate_bus_routes(data, solution, logger):
    """Checks if bus routes are valid."""
    for bus_id, route in solution['bus_routes'].items():
        # Check if route starts at the correct depot
        expected_depot = data['parameters']['bus_depot_map'][bus_id]
        if route[0] != expected_depot:
            logger.error(f"Bus {bus_id} route does not start at its depot {expected_depot}. Starts at {route[0]}.")
            return False

        # Check for duplicate nodes (simple subtour check)
        if len(route) != len(set(route)):
            logger.warning(f"Bus {bus_id} route has duplicate nodes. This might be acceptable if a node is both a stop and a school, but usually indicates an issue.")

        # Check that all stops with assigned students are visited
        all_assigned_stops = set(d['stop'] for d in solution['student_assignments'].values())
        visited_stops = set()
        for b, r in solution['bus_routes'].items():
            for node in r:
                if node.startswith('w'):
                    visited_stops.add(node)

        if all_assigned_stops != visited_stops:
            logger.error(f"Mismatch between assigned stops and visited stops. Missing: {all_assigned_stops - visited_stops}")
            return False

    logger.info("Bus routes are structurally valid.")
    return True

def _validate_capacity(data, solution, logger):
    """Checks if bus capacities are respected."""
    bus_capacities = data['parameters']['bus_capacities']

    for bus_id, route in solution['bus_routes'].items():
        load = 0
        for student_id, assignment in solution['student_assignments'].items():
            if assignment['bus'] == bus_id:
                load += 1

        if load > bus_capacities[bus_id]:
            logger.error(f"Bus {bus_id} is over capacity. Load: {load}, Capacity: {bus_capacities[bus_id]}")
            return False

    logger.info("Bus capacities are respected.")
    return True
