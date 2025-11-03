import time
import random
import json
import sys
import os
import multiprocessing
from datetime import datetime, timezone


# =============================================================================
# --- GLOBAL CONFIGURATION ---
# =============================================================================

# Set the number of concurrent machines to simulate.
# Change this to 25 or 50 as needed.
NUM_MACHINES = 75

# Used for step count estimation (now fixed at 2.0s)
INTERVAL_SECONDS = 2.0

# Used for waiting after a program to run the next one
MIN_WAIT_SECONDS = 10 * 60
MAX_WAIT_SECONDS = 20 * 60

# Used for time in STOPPED Execution after finish program
# Goes to Wait after
MIN_STOPPED_SECONDS = 5 * 60
MAX_STOPPED_SECONDS = 10 * 60

# Used for random downtime after a run
MIN_DOWNTIME_SECONDS = 45 * 60
MAX_DOWNTIME_SECONDS = 60 * 60


TARGET_RPM = 5000
TARGET_FEED_RATE = 2000
TARGET_ROTARY_VELOCITY = 100
AMBIENT_TEMP = 25.0

# Number of times the program is INTERRUPTED during run
# Do Not Change
NUM_INTERRUPTIONS = 1

# Define the explicit Home Position for the axes when inactive
HOME_POSITION = {
    "X": 0.0,
    "Y": 0.0,
    "Z": 10.0,
}

# Program-specific base durations in seconds
PROGRAM_DURATIONS = {
    "PART_A_MILLING": 45 * 60,
    "PART_B_DRILLING": 30 * 60,
    "PART_C_FINISHING": 20 * 60,
}

CONDITION_MESSAGES = {
    "system_condition": {
        "FAULT": "Hydraulic Pressure Critical - System Shutdown Initiated.",
        "WARNING": "Coolant Level Below Minimum Threshold."
    },
    "servo_condition": {
        "FAULT": "X-Axis Servo Drive Overload - E-STOP triggered.",
        "WARNING": "Y-Axis Positional Tracking Error Exceeded Tolerance."
    },
    "tooling_condition": {
        "FAULT": "Tool Magazine Indexing Mechanism Failure.",
        "WARNING": "Tool Life Exceeded on Current Tool. Replacement Suggested."
    }
}

# --- INITIAL STATE TEMPLATE (Used for all machines) ---
MACHINE_STATE_TEMPLATE = {
    "device_name": "SIMULATOR_VMC", # This will be customized per machine
    "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f"),
    "interruption_steps_remaining": 0,
    "s_ovr_spike_steps_remaining": 0,
    "f_ovr_spike_steps_remaining": 0,
    "r_ovr_spike_steps_remaining": 0,
    "s_ovr_trigger_line": 0,
    "f_ovr_trigger_line": 0,
    "r_ovr_trigger_line": 0,
    "data_items": {
        "execution": {"category": "Event", "id": "path1_execution", "value": "READY"},
        "controller_mode": {"category": "Event", "id": "controller1_mode", "value": "MANUAL"},
        "estop": {"category": "Event", "id": "estop", "value": "ARMED"},
        "program_name": {"category": "Event", "id": "path1_program", "value": ""},
        "program_line": {"category": "Event", "id": "path1_line", "value": 0},
        "tool_number": {"category": "Event", "id": "path1_toolid", "value": 1},
        "part_count": {"category": "Event", "id": "path1_part_count", "value": 0},
        "countdown_seconds": {"category": "Sample", "id": "countdown_seconds", "value": 0},
        "single_block": {"category": "Event", "id": "path1_sblk", "value": "OFF"},
        "optional_stop": {"category": "Event", "id": "path1_opstop", "value": 0},
        "spindle_speed_rpm": {"category": "Sample", "id": "path1_spindlespeed", "value": 0},
        "spindle_ovr": {"category": "Event", "id": "path1_rapid_ovr", "value": 100},
        "path_feedrate_ovr": {"category": "Event", "id": "path1_feedrate_ovr", "value": 100},
        "feed_rate_mm_min": {"category": "Sample", "id": "path1_feedrate_act", "value": 0},
        "rotary_velocity_ovr": {"category": "Event", "id": "path1_spindle_ovr", "value": 100},
        "rotary_velocity": {"category": "Sample", "id": "path1_rotaryvelocity", "value": 0},
        "x_axis_load": {"category": "Sample", "id": "X_load", "value": 0.0},
        "y_axis_load": {"category": "Sample", "id": "Y_load", "value": 0.0},
        "z_axis_load": {"category": "Sample", "id": "Z_load", "value": 0.0},
        "x_axis_temp": {"category": "Sample", "id": "X_servo_temp", "value": AMBIENT_TEMP},
        "y_axis_temp": {"category": "Sample", "id": "Y_servo_temp", "value": AMBIENT_TEMP},
        "z_axis_temp": {"category": "Sample", "id": "Z_servo_temp", "value": AMBIENT_TEMP},
        "system_condition": {"category": "Condition", "id": "path1_condition_system", "value": "NORMAL"},
        "servo_condition": {"category": "Condition", "id": "path1_condition_motion", "value": "NORMAL"},
        "tooling_condition": {"category": "Condition", "id": "path1_condition_communications", "value": "NORMAL"},
        "position": {
            "X_ABS": {"category": "Sample", "id": "X_pos_act", "value": HOME_POSITION["X"]},
            "Y_ABS": {"category": "Sample", "id": "Y_pos_act", "value": HOME_POSITION["Y"]},
            "Z_ABS": {"category": "Sample", "id": "Z_pos_act", "value": HOME_POSITION["Z"]},
        }
    }
}

# =============================================================================
# --- SIMULATION UTILITY FUNCTIONS ---
# =============================================================================

def get_utc_timestamp_string():
    """Generates the timestamp in the required ISO 8601 format in UTC."""
    now_utc = datetime.now(timezone.utc)
    return now_utc.strftime("%Y-%m-%dT%H:%M:%S.%f")

def get_current_date_str():
    """Returns the current date in YYYY-MM-DD format."""
    return datetime.now().strftime("%Y-%m-%d")

def filter_output_state(state):
    """Filters out internal simulation control variables that should not be logged to the stream."""
    output_state = state.copy()

    internal_keys = [
        "interruption_steps_remaining", "s_ovr_spike_steps_remaining",
        "f_ovr_spike_steps_remaining", "r_ovr_spike_steps_remaining",
        "s_ovr_trigger_line", "f_ovr_trigger_line", "r_ovr_trigger_line",
        "TOTAL_STEPS", "TOTAL_INTERRUPTED_STEPS", "INTERRUPTION_TRIGGER_LINE",
        "SPIKE_HOLD_STEPS"
    ]

    for key in internal_keys:
        if key in output_state:
            del output_state[key]

    return output_state

def update_state_and_print(state):
    """Updates the timestamp, filters internal keys, and prints the state as a JSON line."""
    state["timestamp"] = get_utc_timestamp_string()
    output_state = filter_output_state(state)
    output_data = json.dumps(output_state, indent=None)
    # Prints to the log file currently redirected to sys.stdout
    print(output_data, flush=True)

def simulate_data_point(state):
    """Generates a new data point based on the previous state."""

    current_execution = state["data_items"]["execution"]["value"]

    # Only enter if not in waiting period
    if state["data_items"]["countdown_seconds"]["value"] == 0:
        # Simulate Status Changes (EXECUTION/MODE)
        INTERRUPTION_TRIGGER_LINE = state.get("INTERRUPTION_TRIGGER_LINE", state.get("TOTAL_STEPS", 1) + 1)
        TOTAL_INTERRUPTED_STEPS = state["TOTAL_INTERRUPTED_STEPS"]
        program_line = state["data_items"]["program_line"]["value"]

        if state["interruption_steps_remaining"] > 0:
            state["data_items"]["execution"]["value"] = "INTERRUPTED"
            state["interruption_steps_remaining"] -= 1
        else:
            if current_execution == "READY":
                state["data_items"]["execution"]["value"] = "ACTIVE"
                state["data_items"]["controller_mode"]["value"] = "AUTOMATIC"
            elif current_execution == "ACTIVE" and program_line > 0 and INTERRUPTION_TRIGGER_LINE > 0 and program_line == INTERRUPTION_TRIGGER_LINE:
                state["interruption_steps_remaining"] = TOTAL_INTERRUPTED_STEPS
                state["data_items"]["execution"]["value"] = "INTERRUPTED"
                state["data_items"]["controller_mode"]["value"] = "AUTOMATIC"
            elif current_execution == "INTERRUPTED":
                state["data_items"]["execution"]["value"] = "ACTIVE"
                state["data_items"]["controller_mode"]["value"] = "AUTOMATIC"


    if current_execution == "ACTIVE":
        #Conditional Program Line Update
        state["data_items"]["program_line"]["value"] += 1

        program_line = state["data_items"]["program_line"]["value"]
        SPIKE_HOLD_STEPS = state.get("SPIKE_HOLD_STEPS", 1)

          # Spindle Spike
        if program_line == state["s_ovr_trigger_line"] and state["s_ovr_spike_steps_remaining"] == 0:
            state["s_ovr_spike_steps_remaining"] = SPIKE_HOLD_STEPS
        if state["s_ovr_spike_steps_remaining"] > 0:
            state["data_items"]["spindle_ovr"]["value"] = 150
            state["s_ovr_spike_steps_remaining"] -= 1
        else:
            state["data_items"]["spindle_ovr"]["value"] = 100

        # Feedrate Spike
        if program_line == state["f_ovr_trigger_line"] and state["f_ovr_spike_steps_remaining"] == 0:
            state["f_ovr_spike_steps_remaining"] = SPIKE_HOLD_STEPS
        if state["f_ovr_spike_steps_remaining"] > 0:
            state["data_items"]["path_feedrate_ovr"]["value"] = 150
            state["f_ovr_spike_steps_remaining"] -= 1
        else:
            state["data_items"]["path_feedrate_ovr"]["value"] = 100

        # Rotary Spike
        if program_line == state["r_ovr_trigger_line"] and state["r_ovr_spike_steps_remaining"] == 0:
            state["r_ovr_spike_steps_remaining"] = SPIKE_HOLD_STEPS
        if state["r_ovr_spike_steps_remaining"] > 0:
            state["data_items"]["rotary_velocity_ovr"]["value"] = 150
            state["r_ovr_spike_steps_remaining"] -= 1
        else:
            state["data_items"]["rotary_velocity_ovr"]["value"] = 100

        # Calculate Speeds and Simulate Movement (when ACTIVE)
        s_ovr = state["data_items"]["spindle_ovr"]["value"] / 100.0
        f_ovr = state["data_items"]["path_feedrate_ovr"]["value"] / 100.0

        current_rpm = state["data_items"]["spindle_speed_rpm"]["value"]
        new_rpm = min(TARGET_RPM * s_ovr, current_rpm + 750)
        state["data_items"]["spindle_speed_rpm"]["value"] = max(0, new_rpm)

        current_feed = state["data_items"]["feed_rate_mm_min"]["value"]
        new_feed = min(TARGET_FEED_RATE * f_ovr, current_feed + 200)
        state["data_items"]["feed_rate_mm_min"]["value"] = max(0, new_feed)

        # Simulate motion
        state["data_items"]["position"]["X_ABS"]["value"] += random.uniform(-0.1, 0.5) * f_ovr
        state["data_items"]["position"]["Y_ABS"]["value"] += random.uniform(-0.3, 0.3) * f_ovr
        state["data_items"]["position"]["Z_ABS"]["value"] -= random.uniform(0.001, 0.05) * f_ovr
        state["data_items"]["position"]["Z_ABS"]["value"] = max(0.0, state["data_items"]["position"]["Z_ABS"]["value"])

        # --- Axis Load Simulation ---
        base_load = f_ovr * random.uniform(5.0, 8.0)
        state["data_items"]["x_axis_load"]["value"] = round(max(1.0, base_load + random.uniform(0, 1.0)), 2)
        state["data_items"]["y_axis_load"]["value"] = round(max(1.0, base_load + random.uniform(0, 1.0)), 2)
        state["data_items"]["z_axis_load"]["value"] = round(max(0.5, base_load * 0.5 + random.uniform(0, 0.5)), 2)

        # --- Axis Temperature Simulation (Slow increase) ---
        temp_increase = random.uniform(0.01, 0.05)
        state["data_items"]["x_axis_temp"]["value"] += temp_increase * random.uniform(0.9, 1.1)
        state["data_items"]["y_axis_temp"]["value"] += temp_increase * random.uniform(0.9, 1.1)
        state["data_items"]["z_axis_temp"]["value"] += temp_increase * random.uniform(0.9, 1.1)

        state["data_items"]["x_axis_temp"]["value"] = round(state["data_items"]["x_axis_temp"]["value"], 2)
        state["data_items"]["y_axis_temp"]["value"] = round(state["data_items"]["y_axis_temp"]["value"], 2)
        state["data_items"]["z_axis_temp"]["value"] = round(state["data_items"]["z_axis_temp"]["value"], 2)

        # Alarms
        state["data_items"]["system_condition"]["value"] = "NORMAL"
        state["data_items"]["servo_condition"]["value"] = "NORMAL"
        state["data_items"]["tooling_condition"]["value"] = "NORMAL"

    else:
        # Overrides reset when not ACTIVE
        state["data_items"]["spindle_ovr"]["value"] = 100
        state["data_items"]["path_feedrate_ovr"]["value"] = 100
        state["data_items"]["rotary_velocity_ovr"]["value"] = 100

        # MANDATE: Set X, Y, Z positions to HOME_POSITION when execution is READY, STOPPED, or INTERRUPTED.
        state["data_items"]["position"]["X_ABS"]["value"] = HOME_POSITION["X"]
        state["data_items"]["position"]["Y_ABS"]["value"] = HOME_POSITION["Y"]
        state["data_items"]["position"]["Z_ABS"]["value"] = HOME_POSITION["Z"]

        # MANDATE: Guarantees loads are zero when the machine is not ACTIVE (includes READY, STOPPED, INTERRUPTED).
        state["data_items"]["x_axis_load"]["value"] = 0.0
        state["data_items"]["y_axis_load"]["value"] = 0.0
        state["data_items"]["z_axis_load"]["value"] = 0.0

        # Speed Reset
        state["data_items"]["spindle_speed_rpm"]["value"] = 0
        state["data_items"]["feed_rate_mm_min"]["value"] = 0
        state["data_items"]["rotary_velocity"]["value"] = 0

        # --- Axis Temperature Decay (Slow) ---
        temp_decay = random.uniform(0.005, 0.02)
        state["data_items"]["x_axis_temp"]["value"] = max(AMBIENT_TEMP, state["data_items"]["x_axis_temp"]["value"] - temp_decay)
        state["data_items"]["y_axis_temp"]["value"] = max(AMBIENT_TEMP, state["data_items"]["y_axis_temp"]["value"] - temp_decay)
        state["data_items"]["z_axis_temp"]["value"] = max(AMBIENT_TEMP, state["data_items"]["z_axis_temp"]["value"] - temp_decay)

        state["data_items"]["x_axis_temp"]["value"] = round(state["data_items"]["x_axis_temp"]["value"], 2)
        state["data_items"]["y_axis_temp"]["value"] = round(state["data_items"]["y_axis_temp"]["value"], 2)
        state["data_items"]["z_axis_temp"]["value"] = round(state["data_items"]["z_axis_temp"]["value"], 2)


    return state

def execute_single_job(current_part_number, starting_state):
    """Executes one complete simulation job for a single machine."""

    global INTERVAL_SECONDS, MIN_STOPPED_SECONDS, MAX_STOPPED_SECONDS

    # --- RANDOMIZE PROGRAM AND DURATION ---
    PROGRAM_OPTIONS = list(PROGRAM_DURATIONS.keys())
    SELECTED_PROGRAM = random.choice(PROGRAM_OPTIONS)
    BASE_DURATION = PROGRAM_DURATIONS[SELECTED_PROGRAM]
    deviation = BASE_DURATION * 0.10
    SIMULATION_DURATION_SECONDS = max(INTERVAL_SECONDS, random.uniform(BASE_DURATION - deviation, BASE_DURATION + deviation))

    # --- DYNAMIC DERIVED CONFIGURATION ---
    TOTAL_STEPS = int(SIMULATION_DURATION_SECONDS / INTERVAL_SECONDS)
    SPIKE_HOLD_STEPS = int(TOTAL_STEPS * 0.10)
    TOTAL_INTERRUPTED_STEPS = int(TOTAL_STEPS * 0.10)
    INTERRUPTION_TRIGGER_LINE = TOTAL_STEPS + 1

    if NUM_INTERRUPTIONS > 0:
        INTERRUPTION_TRIGGER_LINE = max(1, (TOTAL_STEPS - 5) // 2)

    # --- RANDOMIZE OVERRIDE TRIGGER LINES ---
    S_OVR_TRIGGER = random.randint(10, int(TOTAL_STEPS * 0.25))
    F_OVR_TRIGGER = random.randint(int(TOTAL_STEPS * 0.30), int(TOTAL_STEPS * 0.55))
    R_OVR_TRIGGER = random.randint(int(TOTAL_STEPS * 0.60), int(TOTAL_STEPS * 0.85))

    print(f"Program Selected: {SELECTED_PROGRAM}", flush=True)
    print(f"Base Duration: {SIMULATION_DURATION_SECONDS:.2f}s. Estimated Steps: {TOTAL_STEPS}.", flush=True)

    current_state = starting_state.copy()

    # Set run-specific parameters in the state
    current_state["data_items"]["program_name"]["value"] = SELECTED_PROGRAM
    current_state["data_items"]["program_line"]["value"] = 0
    current_state["interruption_steps_remaining"] = 0
    current_state["data_items"]["countdown_seconds"]["value"] = 0

    current_state["s_ovr_trigger_line"] = S_OVR_TRIGGER
    current_state["f_ovr_trigger_line"] = F_OVR_TRIGGER
    current_state["r_ovr_trigger_line"] = R_OVR_TRIGGER
    current_state["TOTAL_STEPS"] = TOTAL_STEPS
    current_state["TOTAL_INTERRUPTED_STEPS"] = TOTAL_INTERRUPTED_STEPS
    current_state["INTERRUPTION_TRIGGER_LINE"] = INTERRUPTION_TRIGGER_LINE
    current_state["SPIKE_HOLD_STEPS"] = SPIKE_HOLD_STEPS

    # Reset transient fields for the start of the job
    current_state["data_items"]["execution"]["value"] = "READY"
    current_state["data_items"]["controller_mode"]["value"] = "MANUAL"
    current_state["data_items"]["x_axis_load"]["value"] = 0.0
    current_state["data_items"]["y_axis_load"]["value"] = 0.0
    current_state["data_items"]["z_axis_load"]["value"] = 0.0

    update_state_and_print(current_state)

    time.sleep(MIN_WAIT_SECONDS // 10)

    start_time = time.time()

    step_counter = 0

    # --- Main Simulation Loop for the Job ---
    while True:

        current_state = simulate_data_point(current_state)

        current_execution = current_state["data_items"]["execution"]["value"]
        if current_execution == "ACTIVE":
            step_counter += 1

        if step_counter > TOTAL_STEPS:
            break

        if step_counter == TOTAL_STEPS:
            current_state["data_items"]["part_count"]["value"] = current_part_number

        update_state_and_print(current_state)
        time.sleep(INTERVAL_SECONDS)


    # --- End of Run Logic: Set Final State to STOPPED ---
    current_state = stopped_state(current_state)

    end_time = time.time()
    actual_duration = end_time - start_time

    print("\n" + "="*40, flush=True)
    print(f"Part {current_part_number} Simulation Complete.", flush=True)
    print(f"Actual Time Taken: {actual_duration:.2f}s", flush=True)
    print("="*40, flush=True)

    # Stay in STOPPED for a bit at end of program
    total_stop_program_time = random.randint(MIN_STOPPED_SECONDS, MAX_STOPPED_SECONDS)
    time.sleep(total_stop_program_time)

    return current_state

def handle_wait(current_state):
    """Handles the long wait period between jobs, injecting a Condition issue randomly and managing the countdown."""

    global INTERVAL_SECONDS, MIN_WAIT_SECONDS, MAX_WAIT_SECONDS

    # --- DYNAMIC COUNTDOWN CALCULATION ---
    total_wait_time = random.randint(MIN_WAIT_SECONDS, MAX_WAIT_SECONDS)
    total_pause_steps = int(total_wait_time / INTERVAL_SECONDS)
    time_per_step_decrement = total_wait_time / total_pause_steps if total_pause_steps > 0 else 0
    time_remaining_for_countdown = total_wait_time
    current_state["data_items"]["countdown_seconds"]["value"] = round(total_wait_time)

    # Determine if there should be an alarm during this time
    SHOULD_INJECT_FAULT_STATE = bool(random.randint(0, 1))
    ISSUE_DURATION_STEPS = 0

    if SHOULD_INJECT_FAULT_STATE:
        ISSUE_DURATION_SECONDS = total_wait_time // 2
        ISSUE_DURATION_STEPS = int(ISSUE_DURATION_SECONDS / INTERVAL_SECONDS)
        fault_condition_key = random.choice(list(CONDITION_MESSAGES.keys()))
        condition_type = random.choice(["FAULT", "WARNING"])
        message = CONDITION_MESSAGES[fault_condition_key][condition_type]

        print(f"--- INJECTING SINGLE CONDITION: {fault_condition_key} as {condition_type} ---", flush=True)

        # 1. Start of issue: First, ensure ALL conditions are NORMAL
        for key in CONDITION_MESSAGES.keys():
            current_state["data_items"][key]["value"] = "NORMAL"

        # Then, set only the selected one to the fault/warning state
        current_state["data_items"][fault_condition_key]["value"] = f"{condition_type}|{message}"


    # 3. Simulate remaining wait time (cooling continues)
    print(f"\n--- PAUSE STARTING: {total_wait_time // 60}m {total_wait_time % 60}s ---", flush=True)
    for _ in range(total_pause_steps):

        # Decrement amount of steps for alarm
        # If 0, clear the alarm
        ISSUE_DURATION_STEPS -= 1
        if ISSUE_DURATION_STEPS == 0:
            print("--- CONDITION CLEARED (Back to NORMAL) ---", flush=True)
            for key in CONDITION_MESSAGES.keys():
                current_state["data_items"][key]["value"] = "NORMAL"

        # Continue to simulate data during the wait
        current_state = simulate_data_point(current_state)
        current_state["data_items"]["execution"]["value"] = "READY"
        current_state["data_items"]["controller_mode"]["value"] = "MANUAL"
        current_state["data_items"]["program_line"]["value"] = 0

        time_remaining_for_countdown -= time_per_step_decrement
        current_state["data_items"]["countdown_seconds"]["value"] = round(max(0, time_remaining_for_countdown))

        update_state_and_print(current_state)
        time.sleep(INTERVAL_SECONDS)

    current_state["data_items"]["countdown_seconds"]["value"] = 0

    return current_state

def enter_stopped_downtime(current_state):
    SHOULD_ENTER_DOWNTIME = random.randint(1,10)
    if SHOULD_ENTER_DOWNTIME == 5:
        current_state = stopped_state(current_state)
        time.sleep(random.randint(MIN_DOWNTIME_SECONDS, MAX_DOWNTIME_SECONDS))

    return current_state

def stopped_state(current_state):
    current_state["data_items"]["execution"]["value"] = "STOPPED"
    current_state["data_items"]["controller_mode"]["value"] = "MANUAL"
    current_state["data_items"]["spindle_speed_rpm"]["value"] = 0
    current_state["data_items"]["feed_rate_mm_min"]["value"] = 0
    current_state["data_items"]["x_axis_load"]["value"] = 0.0
    current_state["data_items"]["y_axis_load"]["value"] = 0.0
    current_state["data_items"]["z_axis_load"]["value"] = 0.0
    current_state["data_items"]["countdown_seconds"]["value"] = 0
    current_state["data_items"]["position"]["X_ABS"]["value"] = HOME_POSITION["X"]
    current_state["data_items"]["position"]["Y_ABS"]["value"] = HOME_POSITION["Y"]
    current_state["data_items"]["position"]["Z_ABS"]["value"] = HOME_POSITION["Z"]

    update_state_and_print(current_state)

    return current_state

# =============================================================================
# --- MULTI-MACHINE EXECUTION ---
# =============================================================================

def run_single_machine_simulation(machine_id):
    """
    Main loop for a single machine simulation process.
    Initializes state, manages log rotation, redirects stdout, and runs jobs continuously.
    """

    # 1. Setup Logging details
    LOG_DIR = "logs"
    ARCHIVE_DIR =  os.path.join(LOG_DIR, "archive")
    LOG_FILENAME_BASE = f"simulation_VMC-{machine_id:02d}.log"
    LOG_FILEPATH = os.path.join(LOG_DIR, LOG_FILENAME_BASE)

    original_stdout = sys.stdout
    log_file_handle = None
    current_log_date = ""

    # 2. Initialize Machine State
    last_state = MACHINE_STATE_TEMPLATE.copy()
    last_state["device_name"] = f"SIMULATOR_VMC-{machine_id:02d}"
    last_state["timestamp"] = get_utc_timestamp_string()

    part_count = 0

    try:
        time.sleep(random.randint(0, 60))
        # 3. Continuous Job Loop
        while True:

            # --- LOG ROTATION CHECK (Start of loop) ---
            new_date = get_current_date_str()

            if new_date != current_log_date:

                # If a file is currently open, close and archive it
                if log_file_handle and not log_file_handle.closed:

                    # 3a. Close the old file
                    log_file_handle.close()
                    sys.stdout = original_stdout # Temporarily restore stdout for console messages

                    # 3b. Rename/Archive the old file
                    old_filepath = LOG_FILEPATH
                    archive_filepath = os.path.join(ARCHIVE_DIR, LOG_FILENAME_BASE.replace(".log", f"_{current_log_date}.log"))

                    while True:
                        try:
                            # Check the operating system and use the respective command
                            if os.name == 'nt':  # Windows
                                cmd = f'copy "{old_filepath}" "{archive_filepath}"'
                            else:  # Unix/Linux
                                cmd = f'cp "{old_filepath}" "{archive_filepath}"'

                            # Copy File
                            os.system(cmd)    

                            print(f"[MACHINE {machine_id:02d}] Log rotation: Archived {old_filepath} to {archive_filepath}", file=sys.__stderr__)
                            break
                        except FileNotFoundError:
                            # This happens if the file existed but was empty before first write, ignore safely
                            pass
                            break
                        except OSError as e:
                            print(f"[MACHINE {machine_id:02d}] Error archiving log file: {e}", file=sys.__stderr__)

                # 3c. Open the new file (or re-open if it's the first run)
                log_file_handle = open(LOG_FILEPATH, 'w')
                sys.stdout = log_file_handle # Redirect stdout to the new file
                current_log_date = new_date
                print(f"*** STARTING NEW LOG FILE ({new_date}) FOR {last_state['device_name']} ***", file=sys.__stderr__, flush=True)


            # --- JOB EXECUTION ---
            part_count += 1

            if part_count > 1:
                last_state = handle_wait(last_state)

            # Chance to enter a stopped downtime for a while
            last_state = enter_stopped_downtime(last_state)

            print(f"\n--- STARTING NEW JOB: PART {part_count} ---", flush=True)
            last_state = execute_single_job(part_count, last_state)

    except KeyboardInterrupt:
        print(f"\nMachine VMC-{machine_id:02d} simulation interrupted. Stopping.", file=sys.__stderr__, flush=True)
    except Exception as e:
        print(f"\nMachine VMC-{machine_id:02d} error: {e}", file=sys.__stderr__, flush=True)
    finally:
        # 4. Restore stdout and close file handle
        sys.stdout = original_stdout
        if log_file_handle and not log_file_handle.closed:
            log_file_handle.close()


def run_multi_machine_simulation():
    """
    Sets up the logging environment and starts the multiprocessing pool.
    """

    LOG_DIR = "logs"
    print(f"Creating log directory: {LOG_DIR}", flush=True)
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
    except OSError as e:
        print(f"Error creating directory {LOG_DIR}: {e}", flush=True)
        sys.exit(1)

    print(f"Starting simulation for {NUM_MACHINES} machines...", flush=True)

    # Generate machine IDs (1, 2, 3, ..., NUM_MACHINES)
    machine_ids = range(1, NUM_MACHINES + 1)

    # Create and start a process for each machine ID
    processes = []
    for machine_id in machine_ids:
        # Use multiprocessing.Process to create independent processes
        process = multiprocessing.Process(target=run_single_machine_simulation, args=(machine_id,))
        processes.append(process)
        process.start()

    try:
        # Wait for all processes to finish (will run indefinitely until interrupted)
        for process in processes:
            process.join()
    except KeyboardInterrupt:
        print("\nStopping all concurrent simulations.", flush=True)
        # Terminate all processes gracefully on interrupt
        for process in processes:
            if process.is_alive():
                process.terminate()

if __name__ == "__main__":
    # Ensure the multiprocessing context starts cleanly
    multiprocessing.freeze_support()
    run_multi_machine_simulation()
