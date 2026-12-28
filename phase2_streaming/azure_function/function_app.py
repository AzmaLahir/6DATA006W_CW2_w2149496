import logging
import json
import azure.functions as func

app = func.FunctionApp()

@app.function_name(name="BlobTriggerAlert")
@app.event_grid_trigger(arg_name="event")
def BlobTriggerAlert(event: func.EventGridEvent):
    logging.info("Event Grid trigger received")

    try:
        data = event.get_json()
        # For blob created events the data contains the blob URL
        blob_url = data.get("url", "")
        logging.info(f"Blob URL: {blob_url}")

        # Simple alert logic for demonstration (coursework threshold)
        logging.warning(
            "ALERT check placeholder | coursework threshold AvgMetricValue > 0.75 "
            "(EVEN track - not an operational policy)"
        )
    except Exception as e:
        logging.error(f"Error: {e}")
