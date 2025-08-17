"""
Data loader for the Multi-Depot School Bus Routing Problem (MDSBR).
This file provides a function to generate a sample problem instance.
"""
import math

def load_default_data():
    """
    Creates and returns a dictionary containing the default problem data.
    """
    print("Loading default sample data...")

    data = {}

    # ==========================================================================
    # == Node Definitions (2 Depots, 5 Stops, 3 Schools)
    # ==========================================================================
    data['nodes'] = [
        {'id': 0, 'type': 'depot',  'x': 0,  'y': 0},
        {'id': 1, 'type': 'depot',  'x': 10, 'y': 10},
        {'id': 2, 'type': 'stop',   'x': 2,  'y': 3},
        {'id': 3, 'type': 'stop',   'x': 4,  'y': 5},
        {'id': 4, 'type': 'stop',   'x': 6,  'y': 2},
        {'id': 5, 'type': 'stop',   'x': 8,  'y': 7},
        {'id': 6, 'type': 'stop',   'x': 3,  'y': 8},
        {'id': 7, 'type': 'school', 'x': 5,  'y': 9},
        {'id': 8, 'type': 'school', 'x': 9,  'y': 4},
        {'id': 9, 'type': 'school', 'x': 7,  'y': 6},
    ]

    # Create helper lists of node indices
    data['depot_indices'] = [i for i, n in enumerate(data['nodes']) if n['type'] == 'depot']
    data['stop_indices'] = [i for i, n in enumerate(data['nodes']) if n['type'] == 'stop']
    data['school_indices'] = [i for i, n in enumerate(data['nodes']) if n['type'] == 'school']

    # Map global node ID to index
    data['node_id_to_idx'] = {n['id']: i for i, n in enumerate(data['nodes'])}

    # ==========================================================================
    # == Bus Data (3 buses)
    # ==========================================================================
    data['buses'] = [
        {'id': 0, 'depot_id': 0, 'capacity': 40, 'fixed_cost': 1000, 'var_cost': 10,
         'speed_coef': 1.0, 'max_time': 120, 'early_penalty': 1, 'late_penalty': 2,
         'overtime_penalty': 20, 'overcapacity_penalty': 50, 'min_start_time': 420, 'max_start_time': 480},
        {'id': 1, 'depot_id': 0, 'capacity': 40, 'fixed_cost': 1000, 'var_cost': 10,
         'speed_coef': 1.2, 'max_time': 120, 'early_penalty': 1, 'late_penalty': 2,
         'overtime_penalty': 20, 'overcapacity_penalty': 50, 'min_start_time': 420, 'max_start_time': 480},
        {'id': 2, 'depot_id': 1, 'capacity': 50, 'fixed_cost': 1200, 'var_cost': 12,
         'speed_coef': 1.0, 'max_time': 150, 'early_penalty': 1, 'late_penalty': 2,
         'overtime_penalty': 20, 'overcapacity_penalty': 60, 'min_start_time': 420, 'max_start_time': 480},
    ]

    # ==========================================================================
    # == School Data (3 schools)
    # ==========================================================================
    data['schools'] = [
        {'id': 0, 'node_idx': data['node_id_to_idx'][7], 'early_time': 510, 'late_time': 525},
        {'id': 1, 'node_idx': data['node_id_to_idx'][8], 'early_time': 520, 'late_time': 535},
        {'id': 2, 'node_idx': data['node_id_to_idx'][9], 'early_time': 525, 'late_time': 540},
    ]
    data['school_id_to_idx'] = {s['id']: i for i, s in enumerate(data['schools'])}
    data['node_idx_to_school_idx'] = {s['node_idx']: i for i, s in enumerate(data['schools'])}


    # ==========================================================================
    # == Student Data (15 students, 5 per school)
    # ==========================================================================
    students = []
    # Students for School 0, allowed stops W0 (id=2), W1 (id=3)
    for i in range(5):
        students.append({'id': i, 'school_id': 0,
                         'allowed_stops': [data['node_id_to_idx'][2], data['node_id_to_idx'][3]]})
    # Students for School 1, allowed stops W2 (id=4), W3 (id=5)
    for i in range(5, 10):
        students.append({'id': i, 'school_id': 1,
                         'allowed_stops': [data['node_id_to_idx'][4], data['node_id_to_idx'][5]]})
    # Students for School 2, allowed stops W4 (id=6), W1 (id=3), W3 (id=5)
    for i in range(10, 15):
        students.append({'id': i, 'school_id': 2,
                         'allowed_stops': [data['node_id_to_idx'][6], data['node_id_to_idx'][3], data['node_id_to_idx'][5]]})
    data['students'] = students

    # ==========================================================================
    # == Travel Time Matrix (Euclidean distance)
    # ==========================================================================
    num_nodes = len(data['nodes'])
    travel_times = [[0] * num_nodes for _ in range(num_nodes)]
    for i in range(num_nodes):
        for j in range(num_nodes):
            if i != j:
                node1 = data['nodes'][i]
                node2 = data['nodes'][j]
                dist = math.sqrt((node1['x'] - node2['x'])**2 + (node1['y'] - node2['y'])**2)
                travel_times[i][j] = int(dist)
    data['travel_times'] = travel_times

    # ==========================================================================
    # == Other Parameters
    # ==========================================================================
    data['dwell_time'] = 3
    data['big_m'] = 10000

    print("Sample data loaded.")
    return data
