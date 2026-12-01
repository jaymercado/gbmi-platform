{#-
    A data test which reads the partitions of the run only (week 4 plan 3.3). The test names
    the model: inside a data test, the node of the run is the test. The integration test loads
    one row of the category "marked" and asks for a partition with the row and for one without.
-#}
select
    slot_date,
    category
from {{ ref('sk3_custom_by_month') }}
where
    category = 'marked'
    and {{ requested_partitions_filter('toYYYYMM(slot_date)', 'sk3_custom_by_month') }}
