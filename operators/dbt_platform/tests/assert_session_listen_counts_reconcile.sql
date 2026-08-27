-- Sessionisation partitions the fact -- it must not create or destroy listens.
-- Total listens across all sessions has to equal the fact exactly.
with sessioned as (select sum(listen_count) as n from {{ ref('fct_sessions') }}),
     fact      as (select count(*)          as n from {{ ref('unified_listen_events') }})
select sessioned.n as sessioned_listens, fact.n as fact_listens
from sessioned, fact
where sessioned.n != fact.n
