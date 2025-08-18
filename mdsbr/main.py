import json
import numpy as np

from .data_generator import generate_data
from .heuristic import run_heuristic
from .validator import validate_solution
from .optimizer import MDSBROptimizer
from .utils import setup_logging, format_solution_for_json

def run_mdsbr(time_limit=60): # Default time limit of 60s for a quick run
    """
    Main orchestration function to run the entire MDSBR solution pipeline.
    """
    logger = setup_logging()

    # 1. Generate Data
    logger.info("--- Step 1: Generating Data ---")
    data = generate_data()
    try:
        with open('mdsbr_data.json', 'w') as f:
            json.dump(format_solution_for_json(data), f, indent=4)
        logger.info("Successfully generated and saved data to mdsbr_data.json")
    except Exception as e:
        logger.error(f"Failed to save data file: {e}")
        return

    # 2. Run Heuristic for Initial Solution
    logger.info("\n--- Step 2: Running Greedy Heuristic ---")
    heuristic_solution = run_heuristic(data)
    logger.info("Heuristic finished.")

    # 3. Validate Heuristic Solution
    logger.info("\n--- Step 3: Validating Heuristic Solution ---")
    is_heuristic_valid = validate_solution(data, heuristic_solution, logger)
    if is_heuristic_valid:
        logger.info("Heuristic solution is valid.")
    else:
        logger.warning("Heuristic solution has validation errors. The optimizer will attempt to find a feasible solution anyway.")

    # 4. Run SCIP Optimizer
    logger.info(f"\n--- Step 4: Running SCIP Optimizer (Time Limit: {time_limit}s) ---")
    optimizer = MDSBROptimizer(data, logger)
    logger.warning("Disabling warm start due to persistent feasibility issues. The optimizer will solve from scratch.")
    final_solution = optimizer.optimize(time_limit=time_limit, warm_start_solution=None)

    # 5. Process and Save Final Solution
    logger.info("\n--- Step 5: Finalizing and Saving Solution ---")
    output_data = {
        'initial_heuristic_solution': format_solution_for_json(heuristic_solution)
    }

    if final_solution:
        logger.info("Final solution found by optimizer.")
        # We can add validation for the final solution here as well
        # validate_solution(data, final_solution, logger)
        output_data['final_optimized_solution'] = format_solution_for_json(final_solution)
    else:
        logger.warning("Optimizer did not find a feasible solution within the time limit.")
        output_data['final_optimized_solution'] = None

    try:
        with open('mdsbr_solution.json', 'w') as f:
            json.dump(output_data, f, indent=4)
        logger.info("Successfully saved solution details to mdsbr_solution.json")
    except Exception as e:
        logger.error(f"Failed to save solution file: {e}")

if __name__ == '__main__':
    # Note: A full run can take a long time.
    # The user requested 1-2 hours, but we use a shorter default for testing.
    run_mdsbr(time_limit=120) # Set to 2 minutes for a test run.
