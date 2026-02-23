from run_simulation import main as run_simulation_main
from scripts.run_migration import main as run_migration_main
from true_data import main as run_true_data_main

def run_pipeline():
    try:
        # Run migration first to ensure any necessary data transformations are done

        # run_true_data_main()


        run_migration_main()
        
        # Then run the main simulation
        run_simulation_main()


    except Exception as e:
        print(f"[ERROR] Pipeline Execution Failed: {e}")

if __name__ == "__main__":
    run_pipeline()