import azure.functions as func
import logging
from azure.cosmos import CosmosClient, exceptions
from azure.storage.blob import BlobServiceClient
from azure.servicebus import ServiceBusClient, ServiceBusMessage
import os
import cv2
import numpy as np
from io import BytesIO
from PIL import Image
from datetime import datetime, timezone
from Models import AnonimizationDbModel, AnonimizationFile
import json
import time
app = func.FunctionApp()

@app.function_name(name="FaceAnonimizationQueueTrigger")
@app.service_bus_queue_trigger(arg_name="anonimizationQueueItem", queue_name="anonimizationrequested", connection="ServiceBusConnection")
def my_queue_trigger_function(anonimizationQueueItem: func.ServiceBusMessage):
    anonymization_id = anonimizationQueueItem.get_body().decode('utf-8')
    logging.info('Processing anonymization task with id %s', anonymization_id)
    start_time = time.time()
    cosmos_client = CosmosClient(os.environ["CosmosDbEndpoint"], credential=os.environ["CosmosDbKey"])
    database = cosmos_client.get_database_client(os.environ["CosmosDbDatabase"])
    container = database.get_container_client("anonimizations")

    try:
        query = f"SELECT * FROM c WHERE c.id = '{anonymization_id}'"
        items = list(container.query_items(query=query, enable_cross_partition_query=True))

        if items:
            anonymization_doc = AnonimizationDbModel(**items[0])
            logging.info('Anonymization found')
        else:
            logging.error(f"No anonymization found with ID {anonymization_id}")
            raise Exception(f'Cannot proceed (no items)')
    except exceptions.CosmosResourceNotFoundError:
        logging.error(f"No anonymization found with ID {anonymization_id}")
        raise Exception(f'Cannot proceed (no resource)')

    if anonymization_doc.status != "Requested":
        logging.warning(f"Skipping anonymization {anonymization_id} as its status is '{anonymization_doc.status}'")
        return

    anonymization_doc.status = "InProgress"
    container.upsert_item(json.loads(anonymization_doc.json()))

    blob_service_client = BlobServiceClient.from_connection_string(os.environ["BlobStorageConnection"])
    input_container = blob_service_client.get_container_client("requested")
    output_container = blob_service_client.get_container_client("completed")

    output_files = []
    error_files = []

    logging.info('Anonymization %s',anonymization_doc)

    anonimization_blobs = {blob.name for blob in input_container.list_blobs(name_starts_with=anonymization_id)}

    for input_file in anonymization_doc.inputFiles:
        blob_id = f"{input_file.id}"
        logging.info('Processing input file %s', input_file)

        if blob_id not in anonimization_blobs:
            logging.warning(f"Blob {blob_id} not found in input container.")
            error_files.append(AnonimizationFile(id=blob_id, originalName=input_file.originalName))
            continue

        logging.info(f"Blob {blob_id} found in input container.")

        blob_client = input_container.get_blob_client(blob_id)

        try:
            blob_data = blob_client.download_blob().readall()

            image = Image.open(BytesIO(blob_data))
            image_np = cv2.cvtColor(np.array(image), cv2.COLOR_RGB2BGR)
            face_cascade = cv2.CascadeClassifier(cv2.data.haarcascades + 'haarcascade_frontalface_default.xml')

            faces = face_cascade.detectMultiScale(image_np, 1.3, 5)
            for (x, y, w, h) in faces:
                face = image_np[y:y + h, x:x + w]
                image_np[y:y + h, x:x + w] = cv2.GaussianBlur(face, (99, 99), 30)

            result_image = Image.fromarray(cv2.cvtColor(image_np, cv2.COLOR_BGR2RGB))
            output_stream = BytesIO()
            result_image.save(output_stream, format='JPEG')
            output_stream.seek(0)

            result_size = output_stream.getbuffer().nbytes

            output_blob_client = output_container.get_blob_client(blob_id)
            output_blob_client.upload_blob(output_stream, overwrite=True)

            output_files.append(AnonimizationFile(id=blob_id, originalName=input_file.originalName, size=result_size))

        except Exception as e:
            logging.error(f"Error processing blob {blob_id}: {e}")
            error_files.append({"blob_name": blob_id, "status": "processing_error", "error": str(e)})

        anonymization_doc.outputFiles = output_files
        anonymization_doc.errorFiles = error_files
        anonymization_doc.dateCompleted = datetime.now(timezone.utc)
        anonymization_doc.success = len(error_files) == 0
        anonymization_doc.status = "Completed" if anonymization_doc.success else "Failed"

        duration = time.time() - start_time
        if duration < 60:
            time.sleep(60 - duration)

        container.upsert_item(json.loads(anonymization_doc.json()))

        service_bus_client = ServiceBusClient.from_connection_string(os.environ["ServiceBusConnection"])
        with service_bus_client.get_queue_sender(queue_name="anonimizationcompleted") as sender:
            message = ServiceBusMessage(anonymization_id)
            sender.send_messages(message)

        logging.info(f"Anonymization process for ID {anonymization_id} completed and notification sent.")