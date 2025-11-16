import json
import os
from google.cloud import run_v2

def run_mdd_job_http(request):
    """
    Cloud Function that triggers the MDD Cloud Run Job.
    
    Expected JSON payload:
    {
        "ohlc": "gs://bucket/path/to/ohlc.csv",
        "trades": "gs://bucket/path/to/trades.csv",
        "fx_rates": "gs://bucket/path/to/fx_rates.csv",
        "out": "gs://bucket/path/to/output.parquet",
        "memory_gb": "29",
        "threads": "8",
        "contract_size": "100000",
        "step": "0.0001"
    }
    """
    data = request.get_json(silent=True) or {}
    
    # Configuration - update these values
    project_id = os.environ.get("PROJECT_ID", "mdd-cloud-infrastructure")
    region = os.environ.get("REGION", "us-central1")
    job_name = os.environ.get("JOB_NAME", "mdd-builder")
    
    # Validate required inputs
    required = ["ohlc", "trades", "fx_rates"]
    missing = [field for field in required if not data.get(field)]
    if missing:
        return (json.dumps({
            "status": "error",
            "error": f"Missing required fields: {', '.join(missing)}"
        }), 400)
    
    # Build environment variables for the job
    env_vars = [
        run_v2.EnvVar(name="OHLC", value=data.get("ohlc")),
        run_v2.EnvVar(name="TRADES", value=data.get("trades")),
        run_v2.EnvVar(name="FX_RATES", value=data.get("fx_rates")),
        run_v2.EnvVar(name="OUT", value=data.get("out", "")),
        run_v2.EnvVar(name="MEMORY_GB", value=data.get("memory_gb", "29")),
        run_v2.EnvVar(name="THREADS", value=data.get("threads", "8")),
        run_v2.EnvVar(name="CONTRACT_SIZE", value=data.get("contract_size", "100000")),
        run_v2.EnvVar(name="STEP", value=data.get("step", "0.0001")),
    ]
    
    try:
        # Create job client and trigger execution
        client = run_v2.JobsClient()
        job_path = f"projects/{project_id}/locations/{region}/jobs/{job_name}"
        
        # Run the job with overridden environment variables
        request_obj = run_v2.RunJobRequest(
            name=job_path,
            overrides=run_v2.RunJobRequest.Overrides(
                container_overrides=[
                    run_v2.RunJobRequest.Overrides.ContainerOverride(
                        env=env_vars
                    )
                ]
            )
        )
        
        # CRITICAL: Start the job but DON'T wait for it to complete
        operation = client.run_job(request=request_obj)
        
        # Return immediately after triggering
        return (json.dumps({
            "status": "success",
            "job_name": job_name,
            "operation_name": operation.name,
            "message": "MDD job started successfully. Job will complete in 20-60 seconds.",
            "note": "Check Cloud Console for job status"
        }), 200)
        
    except Exception as e:
        return (json.dumps({
            "status": "error",
            "error": str(e)
        }), 500)
