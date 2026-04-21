# access to name node
exec_namenode:
	docker exec -it namenode /bin/bash

# access to datanode
exec_datanode:
	docker exec -it datanode /bin/bash

# access to spark master
exec_spark_master:
	docker exec -it spark-master /bin/bash

# access to spark worker
exec_spark_worker: