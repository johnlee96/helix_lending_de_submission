select
    * exclude (product_type),
    lower(product_type) as product_type
from {{ source('raw', 'loans') }}
