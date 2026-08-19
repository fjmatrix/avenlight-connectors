-- GA4 GoogleSQL / BigQuery
--
-- Query parameters:
--   @start_suffix      STRING         Example: "20260715"
--   @end_suffix        STRING         Example: "20260718"
--   @conversion_events ARRAY<STRING>  Example: ["generate_lead", "purchase"]
--
-- The connector must validate project_id and dataset_id before interpolating
-- them into the table identifier.

WITH raw_events AS (
  SELECT
    event_timestamp,
    event_name,
    user_pseudo_id,
    event_bundle_sequence_id,
    batch_ordering_id,
    batch_page_id,
    batch_event_index,

    (
      SELECT value.int_value
      FROM UNNEST(event_params)
      WHERE key = 'ga_session_id'
      LIMIT 1
    ) AS ga_session_id,

    (
      SELECT value.string_value
      FROM UNNEST(event_params)
      WHERE key = 'page_location'
      LIMIT 1
    ) AS page_location,

    (
      SELECT value.string_value
      FROM UNNEST(event_params)
      WHERE key = 'post_type'
      LIMIT 1
    ) AS post_type,

    (
      SELECT value.string_value
      FROM UNNEST(event_params)
      WHERE key = 'cms_website'
      LIMIT 1
    ) AS cms_website,

    COALESCE(
      session_traffic_source_last_click.cross_channel_campaign.source,
      session_traffic_source_last_click.manual_campaign.source,
      collected_traffic_source.manual_source
    ) AS traffic_source,

    COALESCE(
      session_traffic_source_last_click.cross_channel_campaign.medium,
      session_traffic_source_last_click.manual_campaign.medium,
      collected_traffic_source.manual_medium
    ) AS traffic_medium,

    collected_traffic_source.gclid,
    collected_traffic_source.dclid

  FROM
    `{{ project_id }}.{{ dataset_id }}.events_*`

  WHERE
    _TABLE_SUFFIX BETWEEN @start_suffix AND @end_suffix
    AND user_pseudo_id IS NOT NULL
    AND (
      event_name IN ('session_start', 'page_view')
      OR event_name IN UNNEST(@conversion_events)
    )
),

valid_events AS (
  SELECT *
  FROM raw_events
  WHERE ga_session_id IS NOT NULL
),

sessionized AS (
  SELECT
    *,

    CONCAT(
      user_pseudo_id,
      '.',
      CAST(ga_session_id AS STRING)
    ) AS session_id,

    MIN(event_timestamp) OVER (
      PARTITION BY user_pseudo_id, ga_session_id
    ) AS visit_start_micros,

    FIRST_VALUE(traffic_source IGNORE NULLS) OVER (
      PARTITION BY user_pseudo_id, ga_session_id
      ORDER BY
        event_timestamp,
        COALESCE(batch_ordering_id, 0),
        COALESCE(batch_page_id, 0),
        COALESCE(batch_event_index, 0),
        COALESCE(event_bundle_sequence_id, 0)
      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS session_source,

    FIRST_VALUE(traffic_medium IGNORE NULLS) OVER (
      PARTITION BY user_pseudo_id, ga_session_id
      ORDER BY
        event_timestamp,
        COALESCE(batch_ordering_id, 0),
        COALESCE(batch_page_id, 0),
        COALESCE(batch_event_index, 0),
        COALESCE(event_bundle_sequence_id, 0)
      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS session_medium,

    FIRST_VALUE(gclid IGNORE NULLS) OVER (
      PARTITION BY user_pseudo_id, ga_session_id
      ORDER BY
        event_timestamp,
        COALESCE(batch_ordering_id, 0),
        COALESCE(batch_page_id, 0),
        COALESCE(batch_event_index, 0),
        COALESCE(event_bundle_sequence_id, 0)
      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS session_gclid,

    FIRST_VALUE(dclid IGNORE NULLS) OVER (
      PARTITION BY user_pseudo_id, ga_session_id
      ORDER BY
        event_timestamp,
        COALESCE(batch_ordering_id, 0),
        COALESCE(batch_page_id, 0),
        COALESCE(batch_event_index, 0),
        COALESCE(event_bundle_sequence_id, 0)
      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS session_dclid,

    COUNTIF(event_name = 'page_view') OVER (
      PARTITION BY user_pseudo_id, ga_session_id
      ORDER BY
        event_timestamp,
        COALESCE(batch_ordering_id, 0),
        COALESCE(batch_page_id, 0),
        COALESCE(batch_event_index, 0),
        COALESCE(event_bundle_sequence_id, 0),
        CASE WHEN event_name = 'page_view' THEN 0 ELSE 1 END,
        event_name
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS page_hit_number_by_session

  FROM valid_events
),

page_rows AS (
  SELECT
    user_pseudo_id,
    ga_session_id,
    session_id,
    page_hit_number_by_session,

    MIN(visit_start_micros) AS visit_start_micros,

    MIN(
      IF(event_name = 'page_view', event_timestamp, NULL)
    ) AS page_event_micros,

    MAX(
      IF(event_name = 'page_view', page_location, NULL)
    ) AS page_location,

    MAX(
      IF(event_name = 'page_view', post_type, NULL)
    ) AS post_type,

    MAX(
      IF(event_name = 'page_view', cms_website, NULL)
    ) AS cms_website,

    MAX(session_source) AS session_source,
    MAX(session_medium) AS session_medium,
    MAX(session_gclid) AS session_gclid,
    MAX(session_dclid) AS session_dclid,

    COUNTIF(
      event_name IN UNNEST(@conversion_events)
    ) AS conversions_on_page

  FROM sessionized

  WHERE page_hit_number_by_session > 0

  GROUP BY
    user_pseudo_id,
    ga_session_id,
    session_id,
    page_hit_number_by_session

  HAVING COUNTIF(event_name = 'page_view') > 0
),

page_metrics AS (
  SELECT
    *,

    LEAD(page_event_micros) OVER (
      PARTITION BY user_pseudo_id, ga_session_id
      ORDER BY page_hit_number_by_session
    ) AS next_page_event_micros,

    SUM(conversions_on_page) OVER (
      PARTITION BY user_pseudo_id, ga_session_id
    ) AS num_of_sub_in_session

  FROM page_rows
)

SELECT
  CAST(page_hit_number_by_session AS INT64)
    AS page_hit_number_by_session,

  user_pseudo_id
    AS visitor_id,

  CAST(ga_session_id AS STRING)
    AS visit_id,

  user_pseudo_id
    AS client_id,

  TIMESTAMP_MICROS(visit_start_micros)
    AS visit_start_time,

  CASE
    WHEN session_gclid IS NOT NULL
      OR LOWER(session_medium) IN (
        'cpc',
        'ppc',
        'paidsearch',
        'paid-search',
        'paid_search'
      )
      THEN 'Paid Search'

    WHEN session_dclid IS NOT NULL
      OR LOWER(session_medium) IN (
        'display',
        'cpm',
        'banner'
      )
      THEN 'Display'

    WHEN LOWER(session_medium) = 'organic'
      THEN 'Organic Search'

    WHEN LOWER(session_medium) = 'referral'
      THEN 'Referral'

    WHEN
      COALESCE(LOWER(session_source), '(direct)')
        IN ('(direct)', 'direct')
      AND COALESCE(LOWER(session_medium), '(none)')
        IN ('(none)', '(not set)', 'none', '')
      THEN 'Direct'

    ELSE NULL
  END AS channel_grouping,

  post_type
    AS ga_post_type,

  cms_website
    AS ga_cms_website,

  NET.HOST(page_location)
    AS page_hostname,

  COALESCE(
    NULLIF(
      REGEXP_EXTRACT(
        page_location,
        r'^[A-Za-z][A-Za-z0-9+.-]*://[^/?#]+([^?#]*)'
      ),
      ''
    ),
    '/'
  ) AS ga_page_path,

  COALESCE(
    NULLIF(
      REGEXP_EXTRACT(
        page_location,
        r'^[A-Za-z][A-Za-z0-9+.-]*://[^/?#]+([^#]*)'
      ),
      ''
    ),
    '/'
  ) AS ga_page_path_original,

  page_location
    AS ga_full_url,

  COALESCE(
    REGEXP_EXTRACT(page_location, r'\?([^#]*)'),
    ''
  ) AS ga_query_param,

  TIMESTAMP_DIFF(
    TIMESTAMP_MICROS(page_event_micros),
    TIMESTAMP_MICROS(visit_start_micros),
    MILLISECOND
  ) AS min_time,

  TIMESTAMP_DIFF(
    TIMESTAMP_MICROS(
      COALESCE(next_page_event_micros, page_event_micros)
    ),
    TIMESTAMP_MICROS(visit_start_micros),
    MILLISECOND
  ) AS max_time,

  TIMESTAMP_DIFF(
    TIMESTAMP_MICROS(
      COALESCE(next_page_event_micros, page_event_micros)
    ),
    TIMESTAMP_MICROS(page_event_micros),
    MILLISECOND
  ) AS duration,

  CAST(page_hit_number_by_session AS INT64)
    AS hit_number,

  FORMAT_TIMESTAMP(
    '%Y-%m-%dT%H:%M:%E6SZ',
    TIMESTAMP_MICROS(page_event_micros),
    'UTC'
  ) AS ga_hit_timestamp,

  conversions_on_page > 0
    AS form_submission,

  CAST(num_of_sub_in_session AS INT64)
    AS num_of_sub_in_session,

  session_id

FROM page_metrics

WHERE page_location IS NOT NULL

ORDER BY
  session_id,
  page_hit_number_by_session;
