import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from airflow.sdk import DAG, task

HOME = Path("/opt/airflow")
RAW = HOME / "data" / "raw"
RESULTS = HOME / "data" / "results"
PREPARED = HOME / "hotel_bookings.parquet"


def spark_session(name):
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName(name)
        .config("spark.sql.shuffle.partitions", "6")
        .getOrCreate()
    )


@task
def prepare_data():
    with spark_session("prepare_data") as spark:
        for name in ("bookings", "clients", "meal_plans", "room_types"):
            table = spark.read.csv(
                str(RAW / f"{name}.csv"), header=True, inferSchema=True, mode="FAILFAST"
            )
            table.createOrReplaceTempView(name)

        prepared = spark.sql("""
            WITH enriched AS (
                SELECT b.*, c.client_name, c.country_code, c.loyalty_tier, c.registration_year,
                       m.meal_plan, m.price_per_adult, m.price_per_child,
                       r.room_type, r.max_adults, r.max_children, r.base_price,
                       b.weekend_nights + b.week_nights AS total_nights,
                       make_date(b.year, b.month, b.date) AS booking_date,
                       b.n_adults + b.n_children AS total_guests,
                       CAST(b.n_adults * m.price_per_adult + b.n_children * m.price_per_child
                            AS DECIMAL(16, 2)) AS meal_cost_per_night,
                       CASE WHEN b.status = 'Canceled' THEN 1 ELSE 0 END AS is_canceled,
                       CASE WHEN b.status = 'Not_Canceled' THEN 1 ELSE 0 END AS is_not_canceled
                FROM bookings b
                LEFT JOIN clients c ON b.client_ID = c.client_ID
                LEFT JOIN meal_plans m ON b.meal_plan_id = m.meal_plan_id
                LEFT JOIN room_types r ON b.room_type_id = r.room_type_id
            ), arrivals AS (
                SELECT *, date_add(booking_date, CAST(lead_time AS INT)) AS checkin_date
                FROM enriched
            )
            SELECT *, date_add(checkin_date, CAST(total_nights AS INT)) AS checkout_date,
                   CAST(avg_room_price * total_nights + meal_cost_per_night * total_nights
                        + car_parking_space * total_nights AS DECIMAL(18, 2)) AS total_revenue,
                   date_format(booking_date, 'yyyy-MM') AS year_month
            FROM arrivals
        """)
        prepared.write.mode("overwrite").parquet(str(PREPARED))
    return str(PREPARED)


def stay_duration(spark):
    spark.sql("""
        SELECT year, month, AVG(total_nights) AS avg_nights
        FROM confirmed
        GROUP BY year, month
    """).createOrReplaceTempView("monthly_stay")

    monthly = spark.sql("""
        SELECT year, month, ROUND(avg_nights, 2) AS avg_nights,
               ROUND(AVG(avg_nights) OVER (
                   PARTITION BY year ORDER BY month
                   RANGE BETWEEN 2 PRECEDING AND CURRENT ROW
               ), 2) AS moving_avg_3_months
        FROM monthly_stay
        ORDER BY year, month
    """)
    extremes = spark.sql("""
        WITH bounds AS (
            SELECT *, MIN(avg_nights) OVER () AS shortest, MAX(avg_nights) OVER () AS longest
            FROM monthly_stay
        )
        SELECT year, month, ROUND(avg_nights, 2) AS avg_nights,
               avg_nights = shortest AS is_min, avg_nights = longest AS is_max
        FROM bounds
        WHERE avg_nights = shortest OR avg_nights = longest
        ORDER BY year, month
    """)
    rooms = spark.sql("""
        SELECT room_type, ROUND(AVG(total_nights), 2) AS avg_nights
        FROM confirmed GROUP BY room_type ORDER BY room_type
    """)
    return {"monthly": monthly, "extreme_months": extremes, "by_room_type": rooms}


def cancellations(spark):
    top = spark.sql("""
        SELECT month, COUNT(*) AS bookings, SUM(is_canceled) AS cancellations,
               ROUND(100.0 * SUM(is_canceled) / COUNT(*), 2) AS cancellation_pct
        FROM bookings
        WHERE year = 2025
        GROUP BY month
        ORDER BY 100.0 * SUM(is_canceled) / COUNT(*) DESC, month
        LIMIT 3
    """)
    return {"top_3_months_2025": top}


def lead_time(spark):
    monthly = spark.sql("""
        SELECT year, month, ROUND(AVG(lead_time), 2) AS avg_lead_time
        FROM confirmed GROUP BY year, month ORDER BY year, month
    """)
    segments = spark.sql("""
        SELECT market_segment, COUNT(*) AS bookings, MIN(lead_time) AS min_days,
               MAX(lead_time) AS max_days, ROUND(AVG(lead_time), 2) AS avg_days,
               MEDIAN(lead_time) AS median_days, ROUND(STDDEV_POP(lead_time), 2) AS stddev_days
        FROM confirmed GROUP BY market_segment ORDER BY market_segment
    """)
    return {"monthly": monthly, "by_market_segment": segments}


def revenue(spark):
    from pyspark.sql import functions as F

    monthly = spark.sql("""
        SELECT year, month, ROUND(AVG(total_revenue), 2) AS avg_revenue
        FROM confirmed GROUP BY year, month ORDER BY year, month
    """)
    totals = spark.sql("""
        SELECT 'Итого' AS year, month, ROUND(AVG(total_revenue), 2) AS avg_revenue
        FROM confirmed GROUP BY month
    """)
    pivot = (
        monthly.withColumn("year", F.col("year").cast("string"))
        .unionByName(totals)
        .groupBy("year")
        .pivot("month", list(range(1, 13)))
        .agg(F.first("avg_revenue"))
        .orderBy("year")
    )
    return {"monthly": monthly, "pivot": pivot}


def repeat_guests(spark):
    spark.sql("""
        SELECT ID, client_ID, total_revenue FROM bookings WHERE repeated_guest = 1
    """).createOrReplaceTempView("repeat_bookings")
    spark.sql("""
        SELECT COUNT(*) AS bookings, SUM(total_revenue) AS revenue,
               AVG(total_revenue) AS avg_revenue, MEDIAN(total_revenue) AS median_revenue
        FROM repeat_bookings
    """).createOrReplaceTempView("repeat_stats")
    summary = spark.sql("""
        SELECT bookings, revenue, ROUND(avg_revenue, 2) AS avg_revenue,
               ROUND(median_revenue, 2) AS median_revenue
        FROM repeat_stats WHERE bookings > 0
    """)
    top = spark.sql("""
        SELECT b.ID, b.client_ID, b.total_revenue,
               ROUND(100.0 * b.total_revenue / NULLIF(s.revenue, 0), 2) AS share_of_repeat_pct,
               ROUND(100.0 * b.total_revenue / NULLIF(h.revenue, 0), 2) AS share_of_hotel_pct,
               ROUND(b.total_revenue - s.avg_revenue, 2) AS difference_from_avg,
               ROUND(b.total_revenue - s.median_revenue, 2) AS difference_from_median
        FROM repeat_bookings b
        CROSS JOIN repeat_stats s
        CROSS JOIN (SELECT SUM(total_revenue) AS revenue FROM bookings) h
        ORDER BY b.total_revenue DESC, b.ID
        LIMIT 5
    """)
    return {"summary": summary, "top_5_bookings": top}


def occupancy(spark):
    bounds = spark.sql("""
        SELECT MIN(booking_date) AS min_booking_date, MAX(booking_date) AS max_booking_date,
               MIN(checkin_date) AS min_checkin_date, MAX(checkout_date) AS max_checkout_date
        FROM bookings HAVING COUNT(*) > 0
    """)
    spark.sql("""
        SELECT explode(sequence(DATE '2022-01-01', DATE '2026-12-12')) AS stay_date
    """).createOrReplaceTempView("calendar")
    spark.sql("""
        SELECT explode(sequence(checkin_date, date_sub(checkout_date, 1))) AS stay_date,
               total_guests
        FROM confirmed WHERE total_nights > 0
    """).createOrReplaceTempView("guest_nights")
    daily = spark.sql("""
        WITH occupied AS (
            SELECT stay_date, SUM(total_guests) AS guests
            FROM guest_nights GROUP BY stay_date
        )
        SELECT c.stay_date, COALESCE(o.guests, 0) AS guests,
               ROUND(100.0 * COALESCE(o.guests, 0) / 300, 2) AS occupancy_pct
        FROM calendar c LEFT JOIN occupied o ON c.stay_date = o.stay_date
        ORDER BY c.stay_date
    """).cache()
    daily.createOrReplaceTempView("daily_occupancy")
    summary = spark.sql("""
        SELECT ROUND(AVG(guests), 2) AS avg_guests,
               ROUND(100.0 * AVG(guests) / 300, 2) AS avg_occupancy_pct,
               MAX(guests) AS max_guests, MIN(guests) AS min_guests,
               SUM(CASE WHEN guests = 0 THEN 1 ELSE 0 END) AS empty_days
        FROM daily_occupancy
    """)
    busiest = spark.sql("""
        SELECT * FROM daily_occupancy WHERE guests > 0 ORDER BY guests DESC, stay_date LIMIT 5
    """)
    quietest = spark.sql("""
        SELECT * FROM daily_occupancy WHERE guests > 0 ORDER BY guests, stay_date LIMIT 5
    """)
    return {
        "date_range": bounds,
        "daily": daily,
        "summary": summary,
        "top_5": busiest,
        "bottom_5_nonempty": quietest,
    }


QUERIES = {
    "q1_stay_duration": stay_duration,
    "q2_cancellations": cancellations,
    "q3_lead_time": lead_time,
    "q4_revenue": revenue,
    "q5_repeat_guests": repeat_guests,
    "q6_occupancy": occupancy,
}


def json_value(value):
    if isinstance(value, Decimal):
        return float(value)
    return value.isoformat()


@task
def run_query(name, source):
    with spark_session(name) as spark:
        bookings = spark.read.parquet(source)
        bookings.createOrReplaceTempView("bookings")
        bookings.filter("is_not_canceled = 1").createOrReplaceTempView("confirmed")
        tables = QUERIES[name](spark)
        result = {
            key: [row.asDict() for row in table.collect()]
            for key, table in tables.items()
        }
    RESULTS.mkdir(parents=True, exist_ok=True)
    file = RESULTS / f"{name}.json"
    file.write_text(
        json.dumps(
            result, default=json_value, ensure_ascii=False, indent=2, allow_nan=False
        ),
        encoding="utf-8",
    )
    return str(file)


@task
def check_results(paths):
    problems = []
    for number, path in enumerate(paths, 1):
        try:
            result = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            problems.append(f"Запрос {number}. Не удалось прочитать результат. {exc}")
            continue
        if not isinstance(result, dict) or not result:
            problems.append(f"Запрос {number}. Нет данных.")
            continue
        for section, rows in result.items():
            if not isinstance(rows, list) or not rows:
                problems.append(f"Запрос {number}. Нет данных в разделе {section}.")
    if problems:
        raise ValueError("\n".join(problems))


def report_success(context):
    print(f"DAG {context['dag_run'].dag_id} успешно выполнен.")


def report_failure(context):
    print(f"DAG {context['dag_run'].dag_id} завершился с ошибкой.")


with DAG(
    dag_id="hotel_analytics",
    start_date=datetime(2022, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    on_success_callback=report_success,
    on_failure_callback=report_failure,
) as dag:
    prepared_path = prepare_data()
    reports = [
        run_query.override(task_id=name)(name, prepared_path) for name in QUERIES
    ]
    check_results(reports)
