#per channel how many tickets where created.
select * from careplus_db.support_tickets_processed;

select channel, count(*) as total_number
from careplus_db.support_tickets_processed
group by channel
order by total_number DESC;


select status, count(*) as total_number
from careplus_db.support_tickets_processed
group by status
order by total_number DESC;

select agent, count(*) as total_number
from careplus_db.support_tickets_processed
group by agent
order by total_number DESC;

select agent, status, count(*) as total_number
from careplus_db.support_tickets_processed
group by agent, status
order by total_number DESC;

select * from careplus_db.support_logs_processed;

select log_level, count(*) as total_number
from careplus_db.support_logs_processed
group by log_level
order by total_number DESC;


select 
date(created_at) as ticket_date,
count(*) as tickets_count
from support_tickets_processed
group by date(created_at)
order by tickets_count DESC;


#average CPU usage per agent
select
user_agent, round(avg(cpu), 2) as avg_cpu
from support_logs_processed
group by user_agent
order by avg_cpu;
