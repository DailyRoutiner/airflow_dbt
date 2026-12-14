select rcept_no, account_nm, 
thstrm_amount, 
thstrm_add_amount, 
frmtrm_amount, 
frmtrm_q_amount, 
frmtrm_add_amount, 
bfefrmtrm_amount
from {{ source('dart', 'raw_fin_stmts') }}
where (thstrm_amount != '' and try_cast(thstrm_amount as bigint) is null)
or (thstrm_add_amount != '' and try_cast(thstrm_add_amount as bigint) is null)
or (frmtrm_amount != '' and try_cast(frmtrm_amount as bigint) is null)
or (frmtrm_q_amount != '' and try_cast(frmtrm_q_amount as bigint) is null)
or (frmtrm_add_amount != '' and try_cast(frmtrm_add_amount as bigint) is null)
or (bfefrmtrm_amount != '' and try_cast(bfefrmtrm_amount as bigint) is null)
