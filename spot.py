import sys
import subprocess
import os
import time
from datetime import datetime

def main():
    # 1. Validation
    if len(sys.argv) < 2:
        print("Usage: python spot.py <command> [args...]")
        print("Example: python spot.py npm run build")
        sys.exit(1)

    # 2. Configuration
    command = sys.argv[1:]
    cmd_name = command[0]
    
    # Create a nice filename: spot_npm_20231027_103000.log
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    safe_name = "".join(c for c in cmd_name if c.isalnum() or c in "._-")
    log_filename = f"spot_{safe_name}_{timestamp}.log"
    log_path = os.path.join(os.getcwd(), log_filename)

    # 3. User Feedback
    print(f"\033[36m✨ Spotting command: {' '.join(command)}\033[0m")
    print(f"\033[90m📝 Recording to: {log_filename}\033[0m")
    print("-" * 50)

    start_time = time.time()
    return_code = 0

    try:
        # 4. Execution
        # We merge stderr into stdout (stderr=subprocess.STDOUT) so the log file 
        # reads linearly, exactly like the terminal output.
        with open(log_path, 'w', encoding='utf-8') as log_file:
            
            # Write Metadata Header
            log_file.write(f"--- SPOT SESSION START: {datetime.now()} ---\n")
            log_file.write(f"--- COMMAND: {' '.join(command)} ---\n\n")
            
            process = subprocess.Popen(
                command,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,           # Handle as strings, not bytes
                bufsize=1,           # Line buffered (updates in real-time)
                encoding='utf-8',
                errors='replace'     # Don't crash on weird characters
            )

            # 5. The Double-Pipe Loop
            # Read line-by-line from the subprocess
            for line in iter(process.stdout.readline, ''):
                # A. Print to real terminal (User sees this)
                sys.stdout.write(line)
                sys.stdout.flush()
                
                # B. Write to file (Saved forever)
                log_file.write(line)
                # log_file.flush() # Uncomment if you want paranoid durability
            
            # Wait for exit
            process.wait()
            return_code = process.returncode
            
            # Write Metadata Footer
            duration = time.time() - start_time
            log_file.write(f"\n--- SPOT SESSION END: {datetime.now()} ---\n")
            log_file.write(f"--- DURATION: {duration:.2f}s ---\n")
            log_file.write(f"--- EXIT CODE: {return_code} ---\n")

    except KeyboardInterrupt:
        print("\n\n\033[33m🛑 Interrupted by user.\033[0m")
        return_code = 130
    except FileNotFoundError:
        print(f"\n\033[31m❌ Error: Command '{cmd_name}' not found.\033[0m")
        return_code = 127
    except Exception as e:
        print(f"\n\033[31m❌ Unexpected Error: {e}\033[0m")
        return_code = 1

    # 6. Summary
    print("-" * 50)
    if return_code == 0:
        print(f"✅ \033[32mSuccess.\033[0m Log saved to: \033[1m{log_filename}\033[0m")
    else:
        print(f"⚠️  \033[31mFailed (Code {return_code}).\033[0m Log saved to: \033[1m{log_filename}\033[0m")
    
    sys.exit(return_code)

if __name__ == "__main__":
    main()