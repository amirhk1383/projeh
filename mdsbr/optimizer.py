from pyscipopt import Model, quicksum
import numpy as np

class MDSBROptimizer:
    def __init__(self, data, logger):
        self.data = data
        self.logger = logger
        self.model = Model("MDSBR")
        self.vars = {}

    def _get_params(self):
        return self.data['sets'], self.data['parameters']

    def _create_variables(self):
        """Creates all decision variables for the MIP model."""
        sets, params = self._get_params()
        K, B, W, S, D, V = sets['K'], sets['B'], sets['W'], sets['S'], sets['D'], sets['V']

        self.vars['gamma'] = {v: self.model.addVar(vtype="B", name=f"gamma({v})") for v in B}
        self.vars['x'] = {(v, i, j): self.model.addVar(vtype="B", name=f"x({v},{i},{j})") for v in B for i in V for j in V if i != j}
        self.vars['w'] = {(k, i, v): self.model.addVar(vtype="B", name=f"w({k},{i},{v})") for k in K for i in params['authorized_stops'][k] for v in B}
        self.vars['d'] = {(k, v, s): self.model.addVar(vtype="B", name=f"d({k},{v},{s})") for k in K for v in B for s in S}
        self.vars['f'] = {(v, s): self.model.addVar(vtype="B", name=f"f({v},{s})") for v in B for s in S}

        self.vars['r'] = {(v, i): self.model.addVar(vtype="I", name=f"r({v},{i})", lb=-max(params['bus_capacities'].values()), ub=max(params['bus_capacities'].values())) for v in B for i in V}
        self.vars['s_over'] = {v: self.model.addVar(vtype="I", lb=0, name=f"s_over({v})") for v in B}
        self.vars['pickup'] = {(v, i): self.model.addVar(vtype="I", lb=0, name=f"pickup({v},{i})") for v in B for i in W}
        self.vars['delivery'] = {(v, i): self.model.addVar(vtype="I", lb=0, name=f"delivery({v},{i})") for v in B for i in S}
        self.vars['u'] = {(v, i): self.model.addVar(vtype="I", lb=0, ub=len(V), name=f"u({v},{i})") for v in B for i in V}

        self.vars['start'] = {v: self.model.addVar(vtype="C", lb=0, name=f"start({v})") for v in B}
        self.vars['arrival'] = {(v, i): self.model.addVar(vtype="C", lb=0, name=f"arrival({v},{i})") for v in B for i in V}
        self.vars['departure'] = {(v, i): self.model.addVar(vtype="C", lb=0, name=f"departure({v},{i})") for v in B for i in V}
        self.vars['early'] = {(v, s): self.model.addVar(vtype="C", lb=0, name=f"early({v},{s})") for v in B for s in S}
        self.vars['late'] = {(v, s): self.model.addVar(vtype="C", lb=0, name=f"late({v},{s})") for v in B for s in S}
        self.vars['overtime'] = {v: self.model.addVar(vtype="C", lb=0, name=f"overtime({v})") for v in B}

    def _set_objective(self):
        """Sets the objective function."""
        sets, params = self._get_params()
        B, V = sets['B'], sets['V']
        node_map, t_ij = params['node_map'], np.array(params['travel_times'])
        costs = params['costs']

        fixed_costs = quicksum(costs['fixed_cost'][v] * self.vars['gamma'][v] for v in B)
        travel_costs = quicksum(costs['variable_cost'][v] * t_ij[node_map[i], node_map[j]] * self.vars['x'][v, i, j] for v in B for i in V for j in V if i != j)
        overcapacity_costs = quicksum(costs['overcapacity_penalty'][v] * self.vars['s_over'][v] for v in B)
        timewindow_costs = quicksum(costs['timewindow_penalty'][v] * (self.vars['early'][v, s] + self.vars['late'][v, s]) for v in B for s in sets['S'])
        overtime_costs = quicksum(costs['overtime_penalty'][v] * self.vars['overtime'][v] for v in B)

        self.model.setObjective(fixed_costs + travel_costs + overcapacity_costs + timewindow_costs + overtime_costs, "minimize")

    def _add_constraints(self):
        """Adds all constraints to the model."""
        self.logger.info("Adding constraints to the model...")
        sets, params = self._get_params()
        K, B, W, S, D, V = sets['K'], sets['B'], sets['W'], sets['S'], sets['D'], sets['V']
        M = params['M']

        # Activation and Assignment
        for v in B:
            self.model.addCons(quicksum(self.vars['w'][k, i, v] for k in K for i in params['authorized_stops'][k] if (k, i, v) in self.vars['w']) <= M * self.vars['gamma'][v])
            self.model.addCons(self.vars['gamma'][v] <= quicksum(self.vars['w'][k, i, v] for k in K for i in params['authorized_stops'][k] if (k, i, v) in self.vars['w']))
        for k in K:
            self.model.addCons(quicksum(self.vars['w'][k, i, v] for v in B for i in params['authorized_stops'][k] if (k, i, v) in self.vars['w']) == 1)
        for k in K:
            for v in B:
                self.model.addCons(quicksum(self.vars['w'][k, i, v] for i in params['authorized_stops'][k] if (k, i, v) in self.vars['w']) == self.vars['d'][k, v, params['student_school_map'][k]])
                for s in S:
                    if s != params['student_school_map'][k]:
                        self.model.addCons(self.vars['d'][k, v, s] == 0)

        # Network Flow
        for v in B:
            depot = params['bus_depot_map'][v]
            self.model.addCons(quicksum(self.vars['x'][v, depot, j] for j in W + S) == self.vars['gamma'][v])
            for d in D:
                self.model.addCons(quicksum(self.vars['x'][v, i, d] for i in V if i != d) == 0)
            for j in W:
                self.model.addCons(quicksum(self.vars['x'][v, i, j] for i in V if i != j) == quicksum(self.vars['x'][v, j, k] for k in V if k != j))
            for j in S:
                 self.model.addCons(quicksum(self.vars['x'][v, i, j] for i in V if i != j) == quicksum(self.vars['x'][v, j, k] for k in V if k != j) + self.vars['f'][v,j])
            self.model.addCons(quicksum(self.vars['f'][v,s] for s in S) == self.vars['gamma'][v])

        # Capacity
        for v in B:
            depot = params['bus_depot_map'][v]
            self.model.addCons(self.vars['r'][v, depot] == params['bus_capacities'][v] * self.vars['gamma'][v])
            for i in W:
                self.model.addCons(self.vars['pickup'][v, i] == quicksum(self.vars['w'][k, i, v] for k in K if i in params['authorized_stops'][k] and (k, i, v) in self.vars['w']))
            for i in S:
                self.model.addCons(self.vars['delivery'][v, i] == quicksum(self.vars['d'][k, v, i] for k in K))
            for i in V:
                for j in V:
                    if i != j:
                        pickup_j = self.vars['pickup'][v, j] if j in W else 0
                        delivery_j = self.vars['delivery'][v, j] if j in S else 0
                        self.model.addCons(self.vars['r'][v, j] >= self.vars['r'][v, i] - pickup_j + delivery_j - M * (1 - self.vars['x'][v, i, j]))
                        self.model.addCons(self.vars['r'][v, j] <= self.vars['r'][v, i] - pickup_j + delivery_j + M * (1 - self.vars['x'][v, i, j]))
            for i in V:
                self.model.addCons(self.vars['r'][v, i] >= -self.vars['s_over'][v])

        # Time
        t_ij, node_map = np.array(params['travel_times']), params['node_map']
        for v in B:
            depot = params['bus_depot_map'][v]
            self.model.addCons(self.vars['arrival'][v, depot] == self.vars['start'][v])
            self.model.addCons(self.vars['departure'][v, depot] == self.vars['start'][v])
            self.model.addCons(self.vars['start'][v] >= params['T_v_min'] * self.vars['gamma'][v])
            self.model.addCons(self.vars['start'][v] <= params['T_v_max'] * self.vars['gamma'][v])
            for i in W + S:
                self.model.addCons(self.vars['arrival'][v, i] <= M * quicksum(self.vars['x'][v, j, i] for j in V if i != j))
                self.model.addCons(self.vars['departure'][v, i] >= self.vars['arrival'][v, i] + params['DWELL'] - M * (1 - quicksum(self.vars['x'][v, j, i] for j in V if i != j)))
            for i in V:
                for j in V:
                    if i != j:
                        self.model.addCons(self.vars['arrival'][v, j] >= self.vars['departure'][v, i] + t_ij[node_map[i], node_map[j]] - M * (1 - self.vars['x'][v, i, j]))
            for s in S:
                self.model.addCons(self.vars['arrival'][v, s] <= self.vars['start'][v] + params['MAX_T_v'] + self.vars['overtime'][v])
                self.model.addCons(self.vars['early'][v, s] >= params['school_time_windows'][s]['early'] - self.vars['arrival'][v, s])
                self.model.addCons(self.vars['late'][v, s] >= self.vars['arrival'][v, s] - params['school_time_windows'][s]['late'])

        # Subtour Elimination (MTZ)
        for v in B:
            depot = params['bus_depot_map'][v]
            self.model.addCons(self.vars['u'][v, depot] == 0)
            for i in W + S:
                self.model.addCons(self.vars['u'][v, i] >= 1)
            for i in V:
                if i != depot:
                    for j in V:
                        if i != j and j != depot:
                            self.model.addCons(self.vars['u'][v, j] >= self.vars['u'][v, i] + 1 - len(V) * (1 - self.vars['x'][v, i, j]))

    def add_warm_start(self, solution):
        self.logger.info("Adding warm start solution...")
        start_sol = self.model.createSol()
        sets, params = self._get_params()

        # Set gamma_v and initial capacity
        for v in sets['B']:
            if v in solution['buses_used']:
                self.model.setSolVal(start_sol, self.vars['gamma'][v], 1)
                depot = params['bus_depot_map'][v]
                capacity = params['bus_capacities'][v]
                self.model.setSolVal(start_sol, self.vars['r'][v, depot], capacity)
            else:
                self.model.setSolVal(start_sol, self.vars['gamma'][v], 0)

        # Set w_kiv and d_kvs
        for k, assign in solution['student_assignments'].items():
            bus = assign['bus']
            stop = assign['stop']
            school = params['student_school_map'][k]
            self.model.setSolVal(start_sol, self.vars['w'][k, stop, bus], 1)
            self.model.setSolVal(start_sol, self.vars['d'][k, bus, school], 1)

        # Pre-calculate and set pickup and delivery variables
        pickups = {(v, w): 0 for v in sets['B'] for w in sets['W']}
        deliveries = {(v, s): 0 for v in sets['B'] for s in sets['S']}
        for k, assign in solution['student_assignments'].items():
            pickups[(assign['bus'], assign['stop'])] += 1
        for bus_id, route in solution['bus_routes'].items():
            students_on_bus = [k for k, assign in solution['student_assignments'].items() if assign['bus'] == bus_id]
            for school_id in [node for node in route if node.startswith('s')]:
                deliveries[(bus_id, school_id)] = sum(1 for k in students_on_bus if params['student_school_map'][k] == school_id)

        for (v, w), count in pickups.items():
            if count > 0: self.model.setSolVal(start_sol, self.vars['pickup'][v, w], count)
        for (v, s), count in deliveries.items():
            if count > 0: self.model.setSolVal(start_sol, self.vars['delivery'][v, s], count)

        # Set x, u, f, and r for the routes
        for v, route in solution['bus_routes'].items():
            current_capacity = params['bus_capacities'][v]
            for idx, node_id in enumerate(route):
                self.model.setSolVal(start_sol, self.vars['u'][v, node_id], idx)
                if idx < len(route) - 1:
                    j = route[idx + 1]
                    self.model.setSolVal(start_sol, self.vars['x'][v, node_id, j], 1)

                if not node_id.startswith('d'):
                    if node_id.startswith('w'): current_capacity -= pickups.get((v, node_id), 0)
                    elif node_id.startswith('s'): current_capacity += deliveries.get((v, node_id), 0)
                    self.model.setSolVal(start_sol, self.vars['r'][v, node_id], current_capacity)

            if len(route) > 1:
                last_node = route[-1]
                if last_node in sets['S']:
                    self.model.setSolVal(start_sol, self.vars['f'][v, last_node], 1)

        self.model.addSol(start_sol, free=True)
        self.logger.info("Warm start solution added.")

    def optimize(self, time_limit, warm_start_solution=None):
        self._create_variables()
        self._add_constraints()
        self._set_objective()

        if warm_start_solution:
            self.add_warm_start(warm_start_solution)

        self.model.setRealParam('limits/time', time_limit)
        self.model.optimize()

        if self.model.getNSols() > 0:
            self.logger.info(f"Optimization finished. Best objective: {self.model.getObjVal()}")
            return self._extract_solution()
        else:
            self.logger.warning("No solution found.")
            return None

    def _extract_solution(self):
        """Extracts the solution details from the solver."""
        solution = {'bus_routes': {}, 'student_assignments': {}, 'costs': {}, 'stats': {}}
        sol = self.model.getBestSol()
        sets, params = self._get_params()

        # Extract routes and assignments
        for v in sets['B']:
            if self.model.getSolVal(sol, self.vars['gamma'][v]) > 0.5:
                # Reconstruct path
                depot = params['bus_depot_map'][v]
                route = [depot]
                curr = depot
                # Limit path reconstruction to avoid infinite loops if model is wrong
                for _ in range(len(sets['V'])):
                    found_next = False
                    for j in sets['V']:
                        if curr != j and self.model.getSolVal(sol, self.vars['x'][v, curr, j]) > 0.5:
                            route.append(j)
                            curr = j
                            found_next = True
                            break
                    if not found_next or curr in sets['S']:
                        break
                solution['bus_routes'][v] = route

        for k in sets['K']:
            for v in sets['B']:
                for i in params['authorized_stops'][k]:
                    if (k,i,v) in self.vars['w'] and self.model.getSolVal(sol, self.vars['w'][k,i,v]) > 0.5:
                        solution['student_assignments'][k] = {'bus': v, 'stop': i}

        # Extract costs and stats
        solution['stats']['objective_value'] = self.model.getObjVal()
        # ... more stats can be extracted here ...

        return solution
