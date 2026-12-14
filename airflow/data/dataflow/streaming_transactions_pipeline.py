import json
import logging
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms.window import FixedWindows
from apache_beam.io.gcp.pubsub import ReadFromPubSub
from apache_beam.io.gcp.bigquery import WriteToBigQuery

# =====================================================
# CONFIGURATION
# =====================================================

PROJECT_ID = "personalproject051026"
REGION = "us-central1"

INPUT_SUBSCRIPTION = 'projects/personalproject051026/subscriptions/banking_sub'

BQ_TABLE = 'personalproject051026.banking_bronze.bronze_streaming_transactions'


DEADLETTER_TOPIC = 'projects/personalproject051026/topics/banking_deadletter'

BQ_TEMP = "gs://banking_temp_bkt/tempp/"

TEMP_LOCATION = "gs://banking_temp_bkt/tempp/"
STAGING_LOCATION = "gs://banking_temp_bkt/stagingp/"


# =====================================================
# PIPELINE OPTIONS
# =====================================================

pipeline_options = PipelineOptions(
    runner="DataflowRunner",
    project=PROJECT_ID,
    region=REGION,
    temp_location=TEMP_LOCATION,
    staging_location=STAGING_LOCATION,
    streaming=True,
    save_main_session=True
)


# =====================================================
# PARSE & VALIDATE
# =====================================================

class ParseAndValidateEvent(beam.DoFn):

    def process(self, message):

        try:

            event = json.loads(message.decode("utf-8"))

            required_fields = [
                "event_id",
                "transaction_id",
                "account_id",
                "customer_id",
                "amount",
                "currency",
                "transaction_type",
                "channel",
                "merchant",
                "event_ts"
            ]

            for field in required_fields:
                if field not in event:
                    raise ValueError(f"Missing field: {field}")

            event['event_ts'] = datetime.fromisoformat(event["event_ts"].replace("Z", "+00:00"))

            event["ingest_ts"] = datetime.now(timezone.utc)

            yield event

        except Exception as e:
            logging.error(f"Invalid message: {str(e)} | "f"Message: {message}")
            yield beam.pvalue.TaggedOutput("deadletter", message.decode("utf-8"))


# =====================================================
# FORMAT FOR BIGQUERY
# =====================================================

class FormatForBigQuery(beam.DoFn):

    def process(self, event):

        yield {
            "event_id": event["event_id"],
            "transaction_id": event["transaction_id"],
            "account_id": event["account_id"],
            "customer_id": event["customer_id"],
            "amount": float(event["amount"]),
            "currency": event["currency"],
            "transaction_type": event["transaction_type"],
            "channel": event["channel"],
            "merchant": event["merchant"],
            "event_ts": event["event_ts"],
            "ingest_ts": event["ingest_ts"]
        }

# =====================================================
# PIPELINE
# =====================================================

def run():

    with beam.Pipeline(options=pipeline_options) as p:

        # -----------------------------------------
        # READ PUBSUB
        # -----------------------------------------

        events = (
            p
            | "ReadFromPubSub">> ReadFromPubSub(subscription=INPUT_SUBSCRIPTION)
            | "ParseAndValidate">> beam.ParDo(ParseAndValidateEvent()).with_outputs("deadletter",main="valid")
        )

        valid_events = events.valid
        deadletter_events = events.deadletter

        # -----------------------------------------
        # DEAD LETTER
        # -----------------------------------------

        (deadletter_events| "LogDeadLetter">> beam.Map(lambda x: logging.error(f"Deadletter: {x}")))

        # Uncomment if DLQ topic exists

        deadletter_events | "WriteDeadLetter" >> beam.io.WriteToPubSub(DEADLETTER_TOPIC)

        # -----------------------------------------
        # EVENT TIME + WINDOWING
        # -----------------------------------------

        windowed_events = (
            valid_events
            | "AssignEventTime" >> beam.Map(lambda e: beam.window.TimestampedValue(e, e["event_ts"].timestamp()))
            | "WindowInto" >> beam.WindowInto(FixedWindows(60), allowed_lateness=300)
        )

        # -----------------------------------------
        # DEDUPLICATE
        # -----------------------------------------
        deduped_events = (
                    windowed_events
                    | "KeyByEventID" >> beam.Map(lambda event: (event["event_id"], event))
                    | "GroupByEventID" >> beam.GroupByKey()
                    | "RemoveDuplicates" >> beam.Map(lambda item: next(iter(item[1])))
                )
        # -----------------------------------------
        # WRITE TO BIGQUERY
        # -----------------------------------------

        (
            deduped_events
            | "FormatForBQ" >> beam.ParDo(FormatForBigQuery())
            # | beam.Map(print)
            | "WriteToBigQuery" >> WriteToBigQuery(
                table=BQ_TABLE,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
                custom_gcs_temp_location=BQ_TEMP
            )
        )


# =====================================================
# ENTRY POINT
# =====================================================

if __name__ == "__main__":
    run()