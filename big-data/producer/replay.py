def delay_seconds(
    previous_step: int | None, current_step: int, speed: float
) -> float:
    """Return wall seconds between step boundaries.

    Speed is simulated hours per wall-clock hour. A speed of 3600 means one
    simulated hour per wall-clock second. Rows sharing a step have no delay.
    """
    if speed <= 0:
        raise ValueError("speed must be greater than zero")
    if current_step < 1:
        raise ValueError("step must be at least 1")
    if previous_step is None:
        return 0.0
    if current_step < previous_step:
        raise ValueError("source steps must be chronological")
    return (current_step - previous_step) * 3600.0 / speed
