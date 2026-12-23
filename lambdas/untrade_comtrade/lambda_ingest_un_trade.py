import json
import os
import csv
import io
import time
import urllib.parse
import urllib.request
import urllib.error
from datetime import datetime, timezone

import boto3


# =========================================================
# AWS
# =========================================================

s3 = boto3.client("s3")

BUCKET_NAME = os.environ["BUCKET_NAME"]

# EV supply-gap deployment: every object goes under this prefix (bronze/untrade/comtrade_api/).
KEY_PREFIX = os.environ.get("KEY_PREFIX", "")


# =========================================================
# UN COMTRADE PREVIEW API
# =========================================================

COMTRADE_URL = (
    "https://comtradeapi.un.org"
    "/public/v1/preview/C/M/HS"
)

REPORTER_CODE = "842"       # USA

MAX_RECORDS = 1000

# Preview API rate limiting
REQUEST_DELAY = 1.2

# Retry configuration
MAX_RETRIES = 3


# =========================================================
# ENVIRONMENT CONFIGURATION
# =========================================================

PERIOD = os.environ.get(
    "PERIOD",
    "202501"
)

FLOW_CODE = os.environ.get(
    "FLOW_CODE",
    "X"
)


FLOW_NAMES = {
    "X": "exports",
    "M": "imports"
}


if FLOW_CODE not in FLOW_NAMES:
    raise ValueError(
        "FLOW_CODE must be X or M"
    )


FLOW_NAME = FLOW_NAMES[
    FLOW_CODE
]


YEAR = PERIOD[:4]

MONTH = PERIOD[4:6]


# =========================================================
# PRODUCT CATALOG
# =========================================================

PRODUCTS = [

    {
        "product_id": "smartphones",
        "product_name": "Smartphones",
        "hs_code": "851713"
    },

    {
        "product_id": "other_cellular_phones",
        "product_name": "Other Cellular/Wireless Phones",
        "hs_code": "851714"
    },

    {
        "product_id": "routers_switches",
        "product_name": "Routers and Switching Apparatus",
        "hs_code": "851762"
    },

    {
        "product_id": "laptops",
        "product_name": "Portable Computers/Laptops",
        "hs_code": "847130"
    },

    {
        "product_id": "televisions",
        "product_name": "Television Receivers",
        "hs_code": "852872"
    },

    {
        "product_id": "refrigerators",
        "product_name": "Refrigerators and Freezers",
        "hs_code": "841810"
    },

    {
        "product_id": "washing_machines",
        "product_name": "Household Washing Machines",
        "hs_code": "845011"
    },

    {
        "product_id": "air_conditioners",
        "product_name": "Air Conditioners",
        "hs_code": "841510"
    },

    {
        "product_id": "lithium_ion_batteries",
        "product_name": "Lithium-Ion Batteries",
        "hs_code": "850760"
    },

    {
        "product_id": "semiconductor_processors",
        "product_name": (
            "Electronic Integrated Circuits - "
            "Processors and Controllers"
        ),
        "hs_code": "854231"
    },

    {
        "product_id": "semiconductor_memories",
        "product_name": (
            "Electronic Integrated Circuits - "
            "Memories"
        ),
        "hs_code": "854232"
    },

    {
        "product_id": "other_integrated_circuits",
        "product_name": (
            "Other Electronic Integrated Circuits"
        ),
        "hs_code": "854239"
    },

    {
        "product_id": "electrical_conductors",
        "product_name": (
            "Insulated Electrical Conductors "
            "and Connectors"
        ),
        "hs_code": "854442"
    },

    {
        "product_id": "solar_cells",
        "product_name": "Photovoltaic Cells",
        "hs_code": "854143"
    },

    {
        "product_id": "monitors_projectors",
        "product_name": "Monitors and Projectors",
        "hs_code": "852852"
    }

]


# =========================================================
# PARTNER COUNTRIES
# =========================================================

PARTNERS = [

    {
        "code": "156",
        "iso": "CHN",
        "name": "China",
        "region": "East Asia"
    },

    {
        "code": "484",
        "iso": "MEX",
        "name": "Mexico",
        "region": "North America"
    },

    {
        "code": "124",
        "iso": "CAN",
        "name": "Canada",
        "region": "North America"
    },

    {
        "code": "392",
        "iso": "JPN",
        "name": "Japan",
        "region": "East Asia"
    },

    {
        "code": "410",
        "iso": "KOR",
        "name": "South Korea",
        "region": "East Asia"
    },

    {
        "code": "158",
        "iso": "TWN",
        "name": "Taiwan",
        "region": "East Asia"
    },

    {
        "code": "704",
        "iso": "VNM",
        "name": "Vietnam",
        "region": "Southeast Asia"
    },

    {
        "code": "276",
        "iso": "DEU",
        "name": "Germany",
        "region": "Europe"
    },

    {
        "code": "826",
        "iso": "GBR",
        "name": "United Kingdom",
        "region": "Europe"
    },

    {
        "code": "356",
        "iso": "IND",
        "name": "India",
        "region": "South Asia"
    },

    {
        "code": "702",
        "iso": "SGP",
        "name": "Singapore",
        "region": "Southeast Asia"
    },

    {
        "code": "458",
        "iso": "MYS",
        "name": "Malaysia",
        "region": "Southeast Asia"
    },

    {
        "code": "764",
        "iso": "THA",
        "name": "Thailand",
        "region": "Southeast Asia"
    },

    {
        "code": "528",
        "iso": "NLD",
        "name": "Netherlands",
        "region": "Europe"
    },

    {
        "code": "372",
        "iso": "IRL",
        "name": "Ireland",
        "region": "Europe"
    }

]


# =========================================================
# COMTRADE API CALL
# =========================================================

def get_comtrade_data(
    period,
    flow_code,
    hs_code,
    partner_code
):

    # IMPORTANT:
    # Preview endpoint uses "reportercode"
    # not reporterCode.

    params = {

        "reportercode": REPORTER_CODE,

        "period": period,

        "flowCode": flow_code,

        "cmdCode": hs_code,

        "partnerCode": partner_code,

        "maxRecords": MAX_RECORDS,

        "includeDesc": "true"

    }


    query_string = urllib.parse.urlencode(
        params
    )


    url = (
        f"{COMTRADE_URL}"
        f"?{query_string}"
    )


    print(
        f"API REQUEST | "
        f"period={period} | "
        f"flow={flow_code} | "
        f"HS={hs_code} | "
        f"partner={partner_code}"
    )


    request = urllib.request.Request(

        url,

        headers={
            "User-Agent":
                "US-Trade-Intelligence/1.0",
            "Accept":
                "application/json"
        }

    )


    for attempt in range(
        1,
        MAX_RETRIES + 1
    ):

        try:

            with urllib.request.urlopen(
                request,
                timeout=60
            ) as response:

                body = response.read()

                payload = json.loads(
                    body.decode("utf-8")
                )


                print(
                    f"HTTP STATUS: "
                    f"{response.status}"
                )


                return payload, url


        except urllib.error.HTTPError as e:

            error_body = ""

            try:
                error_body = (
                    e.read()
                    .decode("utf-8")
                )
            except Exception:
                pass


            print(
                f"HTTP ERROR {e.code} "
                f"attempt {attempt}/"
                f"{MAX_RETRIES}"
            )


            print(
                f"Response: "
                f"{error_body[:1000]}"
            )


            # Rate limit
            if e.code == 429:

                wait_time = (
                    2 ** attempt
                )

                print(
                    f"Rate limited. "
                    f"Waiting {wait_time}s"
                )

                time.sleep(
                    wait_time
                )

                continue


            return None, url


        except Exception as e:

            print(
                f"REQUEST ERROR "
                f"attempt {attempt}: "
                f"{str(e)}"
            )


            if attempt < MAX_RETRIES:

                time.sleep(
                    2
                )

                continue


            return None, url


    return None, url


# =========================================================
# SAVE RAW JSON
# =========================================================

def save_raw(
    payload,
    api_url,
    product,
    partner,
    timestamp
):

    raw_key = (

        KEY_PREFIX +
        "raw/comtrade/"

        "USA/"

        f"{FLOW_NAME}/"

        f"{YEAR}/"

        f"{PERIOD}/"

        f"{product['product_id']}/"

        f"{partner['iso']}.json"

    )


    records = payload.get(
        "data",
        []
    )


    raw_document = {

        "source":
            "UN Comtrade",

        "source_url":
            api_url,

        "extracted_at":
            timestamp.isoformat(),

        "reporter_code":
            REPORTER_CODE,

        "reporter_iso":
            "USA",

        "flow_code":
            FLOW_CODE,

        "flow":
            FLOW_NAME,

        "period":
            PERIOD,

        "year":
            YEAR,

        "month":
            MONTH,

        "product_id":
            product["product_id"],

        "product_name":
            product["product_name"],

        "hs_code":
            product["hs_code"],

        "partner_code":
            partner["code"],

        "partner_iso":
            partner["iso"],

        "partner_name":
            partner["name"],

        "region":
            partner["region"],

        "record_count":
            len(records),

        "data":
            records

    }


    s3.put_object(

        Bucket=BUCKET_NAME,

        Key=raw_key,

        Body=json.dumps(
            raw_document,
            indent=2
        ).encode("utf-8"),

        ContentType="application/json"

    )


    return raw_key


# =========================================================
# SAVE CSV
# =========================================================

def save_csv(
    records,
    product,
    partner
):

    if not records:

        return None


    all_columns = set()


    for record in records:

        all_columns.update(
            record.keys()
        )


    metadata_columns = [

        "product_id",
        "product_name",
        "hs_code",
        "year",
        "month",
        "period",
        "flow",
        "partner_iso",
        "partner_name",
        "region"

    ]


    all_columns.update(
        metadata_columns
    )


    all_columns = sorted(
        all_columns
    )


    csv_buffer = io.StringIO()


    writer = csv.DictWriter(

        csv_buffer,

        fieldnames=all_columns,

        extrasaction="ignore"

    )


    writer.writeheader()


    for record in records:

        row = dict(record)


        row["product_id"] = (
            product["product_id"]
        )

        row["product_name"] = (
            product["product_name"]
        )

        row["hs_code"] = (
            product["hs_code"]
        )

        row["year"] = YEAR

        row["month"] = MONTH

        row["period"] = PERIOD

        row["flow"] = FLOW_NAME

        row["partner_iso"] = (
            partner["iso"]
        )

        row["partner_name"] = (
            partner["name"]
        )

        row["region"] = (
            partner["region"]
        )


        writer.writerow(row)


    csv_key = (

        KEY_PREFIX +
        "processed/comtrade/"

        "USA/"

        f"{FLOW_NAME}/"

        f"{YEAR}/"

        f"{PERIOD}/"

        f"{product['product_id']}/"

        f"{partner['iso']}.csv"

    )


    s3.put_object(

        Bucket=BUCKET_NAME,

        Key=csv_key,

        Body=(
            csv_buffer
            .getvalue()
            .encode("utf-8")
        ),

        ContentType="text/csv"

    )


    return csv_key


# =========================================================
# LAMBDA HANDLER
# =========================================================

def auto_period(now=None):
    """Month six months back (YYYYMM): monthly Comtrade data is published with a lag."""
    now = now or datetime.now(timezone.utc)
    m = now.year * 12 + now.month - 1 - 6
    return f"{m // 12}{m % 12 + 1:02d}"


def set_period(period):
    """EV supply-gap deployment: the period can come from the event ({"period": "202501"} or "auto")."""
    global PERIOD, YEAR, MONTH
    if period == "auto":
        period = auto_period()
    if not (isinstance(period, str) and len(period) == 6 and period.isdigit()):
        raise ValueError("period must be YYYYMM or auto")
    PERIOD, YEAR, MONTH = period, period[:4], period[4:6]


# EV supply-gap deployment: one invocation may not finish 255 calls inside Lambda's 15-minute limit
# (each call waits REQUEST_DELAY plus the API's own latency and rate limits). The handler stops before the
# limit, records where it stopped, and invokes itself asynchronously to continue ({"start": n}). Counts are
# carried in the event, so the final manifest covers the whole period. At most MAX_PARTS invocations.
STOP_WHEN_REMAINING_MS = 120_000
MAX_PARTS = 8


def _continue_later(context, period, start, part, totals):
    import boto3 as _boto3
    _boto3.client("lambda").invoke(
        FunctionName=context.invoked_function_arn,
        InvocationType="Event",
        Payload=json.dumps({"period": period, "start": start, "part": part, "totals": totals}).encode("utf-8"),
    )


def lambda_handler(event, context):

    event = event if isinstance(event, dict) else {}
    if event.get("period"):
        set_period(str(event["period"]))
    start = int(event.get("start", 0))
    part = int(event.get("part", 1))
    carried = event.get("totals") or {}
    stopped_at = None

    timestamp = datetime.now(
        timezone.utc
    )


    expected_calls = (
        len(PRODUCTS)
        *
        len(PARTNERS)
    )


    print("=" * 70)

    print(
        "UN COMTRADE INGESTION STARTED"
    )

    print(
        f"Reporter       : USA ({REPORTER_CODE})"
    )

    print(
        f"Period         : {PERIOD}"
    )

    print(
        f"Year           : {YEAR}"
    )

    print(
        f"Month          : {MONTH}"
    )

    print(
        f"Flow           : {FLOW_NAME}"
    )

    print(
        f"Products       : {len(PRODUCTS)}"
    )

    print(
        f"Partners       : {len(PARTNERS)}"
    )

    print(
        f"Expected calls : {expected_calls}"
    )

    print(
        f"API endpoint   : {COMTRADE_URL}"
    )

    print("=" * 70)


    total_api_calls = int(carried.get("total_api_calls", 0))
    successful_calls = int(carried.get("successful_calls", 0))
    failed_calls = int(carried.get("failed_calls", 0))
    empty_calls = int(carried.get("empty_calls", 0))
    total_records = int(carried.get("total_records", 0))
    files_created = int(carried.get("files_created", 0))
    print(f"Part           : {part} (starting at call {start + 1})")


    # =====================================================
    # PRODUCT × PARTNER
    #
    # 15 × 15 = 225 API CALLS
    # =====================================================

    for product_index, product in enumerate(
        PRODUCTS,
        start=1
    ):

        if stopped_at is not None:
            break
        if product_index * len(PARTNERS) <= start:
            continue

        print(
            "\n"
            + "-" * 70
        )

        print(
            f"PRODUCT "
            f"{product_index}/"
            f"{len(PRODUCTS)}"
        )

        print(
            f"{product['product_name']} "
            f"| HS {product['hs_code']}"
        )

        print(
            "-" * 70
        )


        for partner_index, partner in enumerate(
            PARTNERS,
            start=1
        ):

            call_index = (product_index - 1) * len(PARTNERS) + (partner_index - 1)
            if call_index < start:
                continue
            if context is not None and context.get_remaining_time_in_millis() < STOP_WHEN_REMAINING_MS:
                stopped_at = call_index
                break

            print(
                f"\nCALL "
                f"{total_api_calls + 1}/"
                f"{expected_calls}"
            )


            # -------------------------------------------------
            # API
            # -------------------------------------------------

            payload, api_url = (
                get_comtrade_data(

                    PERIOD,

                    FLOW_CODE,

                    product["hs_code"],

                    partner["code"]

                )
            )


            total_api_calls += 1


            # -------------------------------------------------
            # FAILURE
            # -------------------------------------------------

            if payload is None:

                failed_calls += 1

                print(
                    f"FAILED | "
                    f"{product['product_id']} | "
                    f"{partner['iso']}"
                )

                time.sleep(
                    REQUEST_DELAY
                )

                continue


            # -------------------------------------------------
            # API ERROR
            # -------------------------------------------------

            api_error = payload.get(
                "error"
            )


            if api_error:

                failed_calls += 1

                print(
                    f"COMTRADE ERROR | "
                    f"{api_error}"
                )

                time.sleep(
                    REQUEST_DELAY
                )

                continue


            # -------------------------------------------------
            # RECORDS
            # -------------------------------------------------

            records = payload.get(
                "data",
                []
            )


            record_count = len(
                records
            )


            if record_count == 0:

                empty_calls += 1

                print(
                    f"EMPTY | "
                    f"{product['product_id']} | "
                    f"{partner['iso']}"
                )

            else:

                successful_calls += 1

                total_records += (
                    record_count
                )


                print(
                    f"SUCCESS | "
                    f"{product['product_id']} | "
                    f"{partner['iso']} | "
                    f"records={record_count}"
                )


                # -------------------------------------------------
                # RAW JSON
                # -------------------------------------------------

                raw_key = save_raw(

                    payload,

                    api_url,

                    product,

                    partner,

                    timestamp

                )


                # -------------------------------------------------
                # CSV
                # -------------------------------------------------

                csv_key = save_csv(

                    records,

                    product,

                    partner

                )


                files_created += 1


                print(
                    f"RAW  : {raw_key}"
                )

                print(
                    f"CSV  : {csv_key}"
                )


            # -------------------------------------------------
            # RATE LIMIT
            # -------------------------------------------------

            time.sleep(
                REQUEST_DELAY
            )


    # =====================================================
    # MANIFEST
    # =====================================================

    manifest = {

        "source":
            "UN Comtrade",

        "api":
            COMTRADE_URL,

        "reporter":
            "USA",

        "reporter_code":
            REPORTER_CODE,

        "year":
            YEAR,

        "month":
            MONTH,

        "period":
            PERIOD,

        "flow":
            FLOW_NAME,

        "flow_code":
            FLOW_CODE,

        "products":
            len(PRODUCTS),

        "partners":
            len(PARTNERS),

        "expected_api_calls":
            expected_calls,

        "total_api_calls":
            total_api_calls,

        "successful_calls":
            successful_calls,

        "empty_calls":
            empty_calls,

        "failed_calls":
            failed_calls,

        "total_records":
            total_records,

        "files_created":
            files_created,

        "completed_at":
            timestamp.isoformat(),

        # EV supply-gap deployment: multi-part runs
        "status": "complete" if stopped_at is None else "partial",
        "parts": part,
        "next_start": stopped_at,
        "updated_at": datetime.now(timezone.utc).isoformat()

    }


    manifest_key = (

        KEY_PREFIX +
        "metadata/comtrade/"

        f"USA/"

        f"{YEAR}/"

        f"{PERIOD}/"

        f"{FLOW_NAME}/"

        "ingestion_manifest.json"

    )


    s3.put_object(

        Bucket=BUCKET_NAME,

        Key=manifest_key,

        Body=json.dumps(

            manifest,

            indent=2

        ).encode("utf-8"),

        ContentType="application/json"

    )

    if stopped_at is not None:
        totals = {"total_api_calls": total_api_calls, "successful_calls": successful_calls,
                  "failed_calls": failed_calls, "empty_calls": empty_calls,
                  "total_records": total_records, "files_created": files_created}
        if part >= MAX_PARTS:
            raise RuntimeError(f"stopped at call {stopped_at + 1} after {part} parts; manifest {manifest_key}")
        _continue_later(context, PERIOD, stopped_at, part + 1, totals)
        print(f"Time limit near: part {part + 1} continues at call {stopped_at + 1} of {expected_calls}")
        return {"statusCode": 202, "message": "UN Comtrade ingestion continues in another invocation",
                "period": PERIOD, "part": part, "next_start": stopped_at, "expected_api_calls": expected_calls,
                "total_api_calls": total_api_calls, "manifest": manifest_key}


    # =====================================================
    # FINAL LOG
    # =====================================================

    print("\n" + "=" * 70)

    print(
        "UN COMTRADE INGESTION COMPLETE"
    )

    print("=" * 70)

    print(
        f"Expected calls : {expected_calls}"
    )

    print(
        f"Actual calls   : {total_api_calls}"
    )

    print(
        f"Successful     : {successful_calls}"
    )

    print(
        f"Empty          : {empty_calls}"
    )

    print(
        f"Failed         : {failed_calls}"
    )

    print(
        f"Records        : {total_records}"
    )

    print(
        f"Files created  : {files_created}"
    )

    print(
        f"Manifest       : {manifest_key}"
    )

    print("=" * 70)


    return {

        "statusCode": 200,

        "message":
            "UN Comtrade ingestion completed",

        "reporter":
            "USA",

        "period":
            PERIOD,

        "flow":
            FLOW_NAME,

        "expected_api_calls":
            expected_calls,

        "total_api_calls":
            total_api_calls,

        "successful_calls":
            successful_calls,

        "empty_calls":
            empty_calls,

        "failed_calls":
            failed_calls,

        "total_records":
            total_records,

        "files_created":
            files_created,

        "manifest":
            manifest_key

    }