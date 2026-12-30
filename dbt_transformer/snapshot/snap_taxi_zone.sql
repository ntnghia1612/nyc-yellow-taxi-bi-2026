{% snapshot snap_taxi_zone %}
{{
    config(
        target_schema='dds',
        unique_key='LocationID',
        strategy='check',
        check_cols=['zone_name', 'borough_name', 'service_zone'],
        invalidate_hard_deletes=True
    )
}}

SELECT
    CAST(LocationID AS INTEGER) AS LocationID,
    CAST(Zone AS VARCHAR) AS zone_name,
    CAST(Borough AS VARCHAR) AS borough_name,
    CAST(service_zone AS VARCHAR) AS service_zone
FROM {{ source('stage', 'taxi_zone') }}

{% endsnapshot %}
