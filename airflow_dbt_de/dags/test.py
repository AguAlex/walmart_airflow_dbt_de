from databricks.sdk import WorkspaceClient
import os
import time

ws = WorkspaceClient(
    host=os.environ["DATABRICKS_HOST"],
    token=os.environ["DATABRICKS_TOKEN"],
)

job_trigger = ws.jobs.run_now(job_id=1118042982392350)

while True:
    job_run = ws.jobs.get_run(run_id=job_trigger.run_id)
    if job_run.state.life_cycle_state in ["TERMINATED", "SKIPPED", "INTERNAL_ERROR"]:
        if job_run.state.result_state == "SUCCESS":
            print("Job completed successfully")
            break
        else:
            raise Exception("Job failed")
            
    time.sleep(5)
