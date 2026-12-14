select *
from {{ ref('market_obt') }}
where date > current_date()