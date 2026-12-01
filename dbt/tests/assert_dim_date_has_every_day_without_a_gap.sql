{#-
    The date dimension starts on 2015-01-01, ends after today and holds every day between its
    first and its last day once.
-#}
select
    min(date) as first_day,
    max(date) as last_day,
    count() as days
from {{ ref('dim_date') }}
having
    first_day != toDate('2015-01-01')
    or last_day <= today()
    or days != dateDiff('day', first_day, last_day) + 1
