"""
Main solver file for the Multi-Depot School Bus Routing Problem (MDSBR).
This file defines the MDSBRSolver class which uses Google OR-Tools CP-SAT solver
to find an optimal solution.
"""

from ortools.sat.python import cp_model
from data_loader import load_default_data

class MDSBRSolver:
    """
    A class to encapsulate the MDSBR model and solver.
    """
    def __init__(self, data):
        self.data = data
        self.model = cp_model.CpModel()
        self.solver = cp_model.CpSolver()
        self.variables = {}
        self.solution = {}

    def solve(self):
        """
        Builds the model, solves it, and returns the status.
        """
        print("--- Building Model ---")
        self._add_variables()
        self._add_objective()
        self._add_constraints()
        print("--- Model Built ---")

        print("--- Starting Solver ---")
        self.solver.parameters.max_time_in_seconds = 30.0
        # self.solver.parameters.log_search_progress = True # Keep disabled for now
        status = self.solver.Solve(self.model)
        status_name = self.solver.StatusName(status)
        print(f"Solver finished with status: {status_name}")

        if status == cp_model.OPTIMAL or status == cp_model.FEASIBLE:
            print(f"Objective value: {self.solver.ObjectiveValue()}")
            self.extract_solution()
            return True
        else:
            print("No solution found.")
            return False

    def _add_variables(self):
        print("Phase 6: Creating All Variables")
        buses = self.data['buses']
        num_buses = len(buses)
        num_students = len(self.data['students'])
        num_nodes = len(self.data['nodes'])
        num_schools = len(self.data['schools'])
        max_capacity = max(b['capacity'] for b in self.data['buses'])
        max_time = sum(b['max_start_time'] + b['max_time'] for b in buses)

        # All variables from previous phases are needed
        self.variables['gamma'] = {v: self.model.NewBoolVar(f'gamma_{v}') for v in range(num_buses)}
        self.variables['w'] = {
            (k, i, v): self.model.NewBoolVar(f'w_{k},{i},{v}')
            for k, s in enumerate(self.data['students']) for i in s['allowed_stops'] for v in range(num_buses)
        }
        self.variables['x'] = {
            (v, i, j): self.model.NewBoolVar(f'x_{v},{i},{j}')
            for v in range(num_buses) for i in range(num_nodes) for j in range(num_nodes) if i != j
        }
        self.variables['d'] = {
            (k, v, s): self.model.NewBoolVar(f'd_{k},{v},{s}')
            for k in range(num_students) for v in range(num_buses) for s in range(num_schools)
        }
        self.variables['f'] = {
            (v, j): self.model.NewBoolVar(f'f_{v},{j}')
            for v in range(num_buses) for j in self.data['school_indices']
        }
        self.variables['r'] = {
            (v, i): self.model.NewIntVar(-max_capacity, max_capacity, f'r_{v},{i}')
            for v in range(num_buses) for i in range(num_nodes)
        }
        self.variables['s_cap'] = {v: self.model.NewIntVar(0, max_capacity, f's_cap_{v}') for v in range(num_buses)}
        self.variables['pickup'] = {
            (v, i): self.model.NewIntVar(0, num_students, f'pickup_{v},{i}')
            for v in range(num_buses) for i in range(num_nodes)
        }
        self.variables['delivery'] = {
            (v, i): self.model.NewIntVar(0, num_students, f'delivery_{v},{i}')
            for v in range(num_buses) for i in range(num_nodes)
        }
        self.variables['start_time'] = {v: self.model.NewIntVar(0, max_time, f'start_{v}') for v in range(num_buses)}
        self.variables['arrival'] = {
            (v, i): self.model.NewIntVar(0, max_time, f'arrival_{v},{i}')
            for v in range(num_buses) for i in range(num_nodes)
        }
        self.variables['departure'] = {
            (v, i): self.model.NewIntVar(0, max_time, f'departure_{v},{i}')
            for v in range(num_buses) for i in range(num_nodes)
        }
        self.variables['early'] = {
            (v, s): self.model.NewIntVar(0, max_time, f'early_{v},{s}')
            for v in range(num_buses) for s in range(num_schools)
        }
        self.variables['late'] = {
            (v, s): self.model.NewIntVar(0, max_time, f'late_{v},{s}')
            for v in range(num_buses) for s in range(num_schools)
        }
        self.variables['overtime'] = {v: self.model.NewIntVar(0, max_time, f'overtime_{v}') for v in range(num_buses)}
        self.variables['last'] = {
            (v, s): self.model.NewBoolVar(f'last_{v},{s}')
            for v in range(num_buses) for s in range(num_schools)
        }

        # Phase 6 Vars
        self.variables['u'] = {
            (v, i): self.model.NewIntVar(0, num_nodes + 1, f'u_{v},{i}')
            for v in range(num_buses) for i in range(num_nodes)
        }

    def _add_objective(self):
        print("Phase 6: Creating Objective")
        # Full objective function
        x = self.variables['x']
        gamma = self.variables['gamma']
        s_cap = self.variables['s_cap']
        early = self.variables['early']
        late = self.variables['late']
        overtime = self.variables['overtime']
        buses = self.data['buses']
        travel_times = self.data['travel_times']
        travel_cost = sum(
            int(travel_times[i][j] * bus['speed_coef'] * bus['var_cost']) * x[v, i, j]
            for v, bus in enumerate(buses) for i in range(len(self.data['nodes'])) for j in range(len(self.data['nodes'])) if i != j
        )
        fixed_cost = sum(bus['fixed_cost'] * gamma[v] for v, bus in enumerate(buses))
        overcapacity_penalty = sum(bus['overcapacity_penalty'] * s_cap[v] for v, bus in enumerate(buses))
        time_window_penalty = sum(
            bus['early_penalty'] * early[v, s] + bus['late_penalty'] * late[v, s]
            for v, bus in enumerate(buses) for s in range(len(self.data['schools']))
        )
        overtime_penalty = sum(bus['overtime_penalty'] * overtime[v] for v, bus in enumerate(buses))
        self.model.Minimize(travel_cost + fixed_cost + overcapacity_penalty + time_window_penalty + overtime_penalty)

    def _add_constraints(self):
        print("Phase 6: Adding All Constraints")
        # This method contains all constraints from all phases
        gamma = self.variables['gamma']
        w = self.variables['w']
        x = self.variables['x']
        d = self.variables['d']
        f = self.variables['f']
        r = self.variables['r']
        s_cap = self.variables['s_cap']
        pickup = self.variables['pickup']
        delivery = self.variables['delivery']
        start_time = self.variables['start_time']
        arrival = self.variables['arrival']
        departure = self.variables['departure']
        early = self.variables['early']
        late = self.variables['late']
        overtime = self.variables['overtime']
        last = self.variables['last']
        u = self.variables['u']

        num_buses = len(self.data['buses'])
        num_nodes = len(self.data['nodes'])
        num_students = len(self.data['students'])
        stop_indices = self.data['stop_indices']
        school_indices = self.data['school_indices']
        travel_times = self.data['travel_times']
        dwell_time = self.data['dwell_time']

        # --- All Constraints ---
        for v in range(num_buses):
            bus = self.data['buses'][v]
            bus_depot_idx = self.data['node_id_to_idx'][bus['depot_id']]

            # Assignment & Activation
            students_on_bus_v = [w[k, i, v] for k, s in enumerate(self.data['students']) for i in s['allowed_stops']]
            self.model.Add(sum(students_on_bus_v) >= 1).OnlyEnforceIf(gamma[v])
            self.model.Add(sum(students_on_bus_v) == 0).OnlyEnforceIf(gamma[v].Not())

            # Network Flow
            self.model.Add(sum(x[v, bus_depot_idx, j] for j in range(num_nodes) if j != bus_depot_idx) == gamma[v])
            for j in stop_indices:
                self.model.Add(sum(x[v, i, j] for i in range(num_nodes) if i != j) == sum(x[v, j, k] for k in range(num_nodes) if k != j))
            for j in school_indices:
                self.model.Add(sum(x[v, i, j] for i in range(num_nodes) if i != j) == sum(x[v, j, k] for k in range(num_nodes) if k != j) + f[v, j])
            self.model.Add(sum(f[v, j] for j in school_indices) == gamma[v])

            # Capacity
            for i in range(num_nodes):
                if i in stop_indices:
                    self.model.Add(pickup[v, i] == sum(w[k, i, v] for k, s in enumerate(self.data['students']) if (k,i,v) in w))
                    self.model.Add(delivery[v, i] == 0)
                elif i in school_indices:
                    s_idx = self.data['node_idx_to_school_idx'][i]
                    self.model.Add(delivery[v, i] == sum(d[k, v, s_idx] for k in range(num_students) if (k,v,s_idx) in d))
                    self.model.Add(pickup[v, i] == 0)
                else:
                    self.model.Add(pickup[v, i] == 0)
                    self.model.Add(delivery[v, i] == 0)
            self.model.Add(r[v, bus_depot_idx] == bus['capacity']).OnlyEnforceIf(gamma[v])
            for i in range(num_nodes):
                for j in range(num_nodes):
                    if i == j: continue
                    self.model.Add(r[v, j] == r[v, i] - pickup[v, j] + delivery[v, j]).OnlyEnforceIf(x[v, i, j])
            for i in range(num_nodes):
                self.model.Add(r[v, i] >= -s_cap[v])
                self.model.Add(r[v, i] == 0).OnlyEnforceIf(gamma[v].Not())

            # Time
            is_visited = {i: self.model.NewBoolVar(f'is_visited_{v},{i}') for i in range(num_nodes)}
            for i in range(num_nodes):
                in_degree = sum(x[v,j,i] for j in range(num_nodes) if i!=j)
                self.model.Add(in_degree >= 1).OnlyEnforceIf(is_visited[i])
                self.model.Add(in_degree == 0).OnlyEnforceIf(is_visited[i].Not())
            self.model.Add(arrival[v, bus_depot_idx] == start_time[v])
            self.model.Add(departure[v, bus_depot_idx] == start_time[v])
            self.model.Add(start_time[v] >= bus['min_start_time']).OnlyEnforceIf(gamma[v])
            self.model.Add(start_time[v] <= bus['max_start_time']).OnlyEnforceIf(gamma[v])
            self.model.Add(start_time[v] == 0).OnlyEnforceIf(gamma[v].Not())
            for i in range(num_nodes):
                if i in stop_indices or i in school_indices:
                    self.model.Add(departure[v, i] == arrival[v, i] + dwell_time).OnlyEnforceIf(is_visited[i])
                for j in range(num_nodes):
                    if i == j: continue
                    travel = int(travel_times[i][j] * bus['speed_coef'])
                    self.model.Add(arrival[v, j] == departure[v, i] + travel).OnlyEnforceIf(x[v, i, j])
            for s_idx, school in enumerate(self.data['schools']):
                s_node_idx = school['node_idx']
                self.model.Add(last[v, s_idx] == f[v, s_node_idx])
                self.model.Add(arrival[v, s_node_idx] <= start_time[v] + bus['max_time'] + overtime[v]).OnlyEnforceIf(last[v,s_idx])
                self.model.Add(early[v, s_idx] >= school['early_time'] - arrival[v, s_node_idx])
                self.model.Add(late[v, s_idx] >= arrival[v, s_node_idx] - school['late_time'])
                self.model.Add(early[v, s_idx] == 0).OnlyEnforceIf(is_visited[s_node_idx].Not())
                self.model.Add(late[v, s_idx] == 0).OnlyEnforceIf(is_visited[s_node_idx].Not())

            # Subtour Elimination (MTZ)
            non_depot_indices = self.data['stop_indices'] + self.data['school_indices']
            self.model.Add(u[v, bus_depot_idx] == 1).OnlyEnforceIf(gamma[v])
            for i in range(num_nodes):
                if i == bus_depot_idx: continue
                self.model.Add(u[v, i] == 0).OnlyEnforceIf(is_visited[i].Not())
            for i in non_depot_indices:
                self.model.Add(u[v, i] >= 2).OnlyEnforceIf(is_visited[i])
            for i in range(num_nodes):
                for j in non_depot_indices:
                    if i == j: continue
                    self.model.Add(u[v, j] >= u[v, i] + 1).OnlyEnforceIf(x[v, i, j])

        # Student-level constraints
        for k, student in enumerate(self.data['students']):
            self.model.AddExactlyOne(w[k, i, v] for i in student['allowed_stops'] for v in range(num_buses))
            s_k = self.data['school_id_to_idx'][student['school_id']]
            s_k_node_idx = self.data['schools'][s_k]['node_idx']
            for v in range(num_buses):
                self.model.Add(sum(w[k, i, v] for i in student['allowed_stops']) == d[k, v, s_k])
                for i in student['allowed_stops']:
                    self.model.Add(sum(x[v, j, i] for j in range(num_nodes) if j != i) >= w[k, i, v])
                self.model.Add(sum(x[v, i, s_k_node_idx] for i in range(num_nodes) if i != s_k_node_idx) >= d[k, v, s_k])
                for i in student['allowed_stops']:
                    self.model.Add(arrival[v, s_k_node_idx] >= arrival[v, i]).OnlyEnforceIf(w[k, i, v])

    def extract_solution(self):
        print("Extracting solution...")
        self.solution = {
            'total_cost': self.solver.ObjectiveValue(),
            'active_buses': []
        }

        gamma = self.variables['gamma']
        start_time = self.variables['start_time']
        arrival = self.variables['arrival']
        departure = self.variables['departure']
        pickup = self.variables['pickup']
        delivery = self.variables['delivery']
        w = self.variables['w']
        u = self.variables['u']

        num_buses = len(self.data['buses'])
        num_nodes = len(self.data['nodes'])

        for v in range(num_buses):
            if self.solver.Value(gamma[v]) == 0:
                continue

            bus_summary = {
                'bus_id': v,
                'bus_capacity': self.data['buses'][v]['capacity'],
                'start_time': self.solver.Value(start_time[v]),
                'route_details': [],
                'student_assignments': {}
            }

            visited_nodes = []
            for i in range(num_nodes):
                if self.solver.Value(u[v,i]) > 0:
                    visited_nodes.append((i, int(self.solver.Value(u[v,i]))))

            visited_nodes.sort(key=lambda item: item[1])

            current_load = 0
            for node_idx, seq in visited_nodes:
                node_info = self.data['nodes'][node_idx]
                pickup_count = self.solver.Value(pickup[v, node_idx])
                delivery_count = self.solver.Value(delivery[v, node_idx])
                current_load += pickup_count - delivery_count
                details = {
                    'node_idx': node_idx,
                    'node_id': node_info['id'],
                    'node_type': node_info['type'],
                    'arrival': self.solver.Value(arrival[v, node_idx]),
                    'departure': self.solver.Value(departure[v, node_idx]),
                    'pickup_count': pickup_count,
                    'delivery_count': delivery_count,
                    'load_after': current_load,
                }
                bus_summary['route_details'].append(details)

            student_assignments = {}
            for k, student in enumerate(self.data['students']):
                for i in student['allowed_stops']:
                    if (k,i,v) in w and self.solver.Value(w[k,i,v]) == 1:
                        student_assignments[k] = {'pickup_stop_node_id': self.data['nodes'][i]['id']}

            bus_summary['student_assignments'] = student_assignments
            self.solution['active_buses'].append(bus_summary)

    def print_solution(self):
        print("\n" + "="*50)
        print(" " * 15 + "SOLUTION SUMMARY")
        print("="*50)
        print(f"Total Cost: {self.solution['total_cost']:.2f}")
        print(f"Active Buses: {len(self.solution['active_buses'])} of {len(self.data['buses'])}")

        for bus_sol in self.solution['active_buses']:
            bus_info = self.data['buses'][bus_sol['bus_id']]
            print("\n" + "-"*50)
            print(f"  Bus {bus_sol['bus_id']} (Depot {bus_info['depot_id']}, Capacity {bus_info['capacity']})")
            print(f"  Start Time: {bus_sol['start_time'] // 60:02d}:{bus_sol['start_time'] % 60:02d}")

            route_str = " -> ".join([str(n['node_id']) for n in bus_sol['route_details']])
            print(f"  Route: {route_str}")

            print("  Stops:")
            for node_detail in bus_sol['route_details']:
                if node_detail['node_type'] == 'depot': continue
                arrival_str = f"{node_detail['arrival'] // 60:02d}:{node_detail['arrival'] % 60:02d}"
                print(f"    - Node {node_detail['node_id']} ({node_detail['node_type']})")
                print(f"      Arrival: {arrival_str}, "
                      f"Pickups: {node_detail['pickup_count']}, "
                      f"Deliveries: {node_detail['delivery_count']}, "
                      f"Load: {node_detail['load_after']}")

            print("  Student Assignments:")
            if not bus_sol['student_assignments']:
                print("    None")
            else:
                for student_id, assignment in bus_sol['student_assignments'].items():
                    print(f"    - Student {student_id} at stop {assignment['pickup_stop_node_id']}")
        print("\n" + "="*50)


    def validate_solution(self):
        print("\nValidating solution...")
        all_assigned_students = set()
        total_students = len(self.data['students'])

        for bus_sol in self.solution['active_buses']:
            bus_capacity = bus_sol['bus_capacity']
            for node_detail in bus_sol['route_details']:
                assert node_detail['load_after'] <= bus_capacity, \
                    f"Validation Error: Bus {bus_sol['bus_id']} exceeds capacity at node {node_detail['node_id']}"

            for student_id in bus_sol['student_assignments']:
                assert student_id not in all_assigned_students, \
                    f"Validation Error: Student {student_id} assigned to multiple buses."
                all_assigned_students.add(student_id)

        assert len(all_assigned_students) == total_students, \
            f"Validation Error: Not all students assigned! Assigned {len(all_assigned_students)} of {total_students}"

        print("Solution is valid.")


if __name__ == '__main__':
    print("--- MDSBR Incremental Solver ---")
    problem_data = load_default_data()
    solver_instance = MDSBRSolver(problem_data)

    if solver_instance.solve():
        solver_instance.print_solution()
        solver_instance.validate_solution()

    print("\n--- Program Finished ---")
