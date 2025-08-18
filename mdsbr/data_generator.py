import json
import random
import numpy as np
from .utils import calculate_distance, format_solution_for_json

def generate_data(seed=42):
    """
    Generates a complete, random dataset for the MDSBR problem.
    """
    random.seed(seed)
    np.random.seed(seed)

    # 1. Set Sizes
    NUM_STUDENTS = 100
    NUM_STOPS = 120
    NUM_BUSES = 20
    NUM_SCHOOLS = 4
    NUM_DEPOTS = 4

    # 2. Generate Locations (e.g., in a 100x100 grid)
    locations = {
        'students': {f'k{i}': tuple(np.random.rand(2) * 100) for i in range(NUM_STUDENTS)},
        'stops': {f'w{i}': tuple(np.random.rand(2) * 100) for i in range(NUM_STOPS)},
        'schools': {f's{i}': tuple(np.random.rand(2) * 100) for i in range(NUM_SCHOOLS)},
        'depots': {f'd{i}': tuple(np.random.rand(2) * 100) for i in range(NUM_DEPOTS)}
    }

    # 3. Student and Bus Assignments
    student_school_map = {f'k{i}': f's{random.randint(0, NUM_SCHOOLS - 1)}' for i in range(NUM_STUDENTS)}

    # Assign 3 closest stops to each student
    authorized_stops = {}
    for k_id, k_loc in locations['students'].items():
        distances = [(w_id, calculate_distance(k_loc, w_loc)) for w_id, w_loc in locations['stops'].items()]
        distances.sort(key=lambda x: x[1])
        authorized_stops[k_id] = [dist[0] for dist in distances[:3]]

    bus_depot_map = {f'b{i}': f'd{i % NUM_DEPOTS}' for i in range(NUM_BUSES)}
    bus_capacities = {f'b{i}': random.randint(25, 40) for i in range(NUM_BUSES)}

    # 4. Time and Cost Parameters
    school_time_windows = {f's{i}': {'early': 450, 'late': 480} for i in range(NUM_SCHOOLS)} # 7:30 - 8:00 AM

    costs = {
        'fixed_cost': {f'b{i}': 100 for i in range(NUM_BUSES)},
        'variable_cost': {f'b{i}': 1.5 for i in range(NUM_BUSES)},
        'overcapacity_penalty': {f'b{i}': 200 for i in range(NUM_BUSES)},
        'timewindow_penalty': {f'b{i}': 2 for i in range(NUM_BUSES)},
        'overtime_penalty': {f'b{i}': 5 for i in range(NUM_BUSES)}
    }

    # 5. Node and Travel Time Matrix
    # V = D U W U S
    depot_nodes = sorted(locations['depots'].keys())
    stop_nodes = sorted(locations['stops'].keys())
    school_nodes = sorted(locations['schools'].keys())

    # Create a unified list of nodes and a mapping to their locations
    all_nodes = depot_nodes + stop_nodes + school_nodes
    node_locations = {}
    node_locations.update(locations['depots'])
    node_locations.update(locations['stops'])
    node_locations.update(locations['schools'])

    node_map = {name: i for i, name in enumerate(all_nodes)}

    # Calculate travel time matrix (assuming time = distance)
    num_all_nodes = len(all_nodes)
    travel_times = np.zeros((num_all_nodes, num_all_nodes))
    for i in range(num_all_nodes):
        for j in range(num_all_nodes):
            node1_id = all_nodes[i]
            node2_id = all_nodes[j]
            travel_times[i, j] = calculate_distance(node_locations[node1_id], node_locations[node2_id])

    # 6. Assemble Final Data Dictionary
    data = {
        'sets': {
            'K': sorted(locations['students'].keys()),
            'B': sorted(bus_capacities.keys()),
            'W': stop_nodes,
            'S': school_nodes,
            'D': depot_nodes,
            'V': all_nodes
        },
        'parameters': {
            'locations': locations,
            'student_school_map': student_school_map,
            'authorized_stops': authorized_stops,
            'bus_depot_map': bus_depot_map,
            'bus_capacities': bus_capacities,
            'school_time_windows': school_time_windows,
            'costs': costs,
            'travel_times': travel_times.tolist(),
            'node_map': node_map,
            'DWELL': 3,
            'T_v_min': 390, # 6:30 AM
            'T_v_max': 450, # 7:30 AM
            'MAX_T_v': 120, # Max route duration
            'M': 10000
        }
    }

    return data

if __name__ == '__main__':
    # Generate the data and save it to a file
    mdsbr_data = generate_data()

    # Format for JSON
    mdsbr_data_json = format_solution_for_json(mdsbr_data)

    with open('mdsbr_data.json', 'w') as f:
        json.dump(mdsbr_data_json, f, indent=4)

    print("MDSBR data generated and saved to mdsbr_data.json")
