import logging
import numpy as np

def setup_logging():
    """Sets up basic logging for the application."""
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    return logging.getLogger('MDSBR')

def calculate_distance(point1, point2):
    """
    Calculates the Euclidean distance between two points.

    Args:
        point1 (tuple or list): Coordinates of the first point (x, y).
        point2 (tuple or list): Coordinates of the second point (x, y).

    Returns:
        float: The Euclidean distance.
    """
    return np.linalg.norm(np.array(point1) - np.array(point2))

def format_solution_for_json(solution):
    """
    Converts numpy types in the solution to native Python types for JSON serialization.
    """
    if isinstance(solution, dict):
        return {k: format_solution_for_json(v) for k, v in solution.items()}
    elif isinstance(solution, list):
        return [format_solution_for_json(i) for i in solution]
    elif isinstance(solution, (np.int64, np.int32, np.float64, np.float32)):
        return_value = solution.item()
        # check if is integer
        if int(return_value) == return_value:
            return int(return_value)
        return float(return_value)
    return solution
