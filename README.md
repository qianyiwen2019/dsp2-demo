
1. MySQL -> MySQL 增量
MysqlCanalCdcExtractor -> Pipeline (with: Queue) -> Processors -> TableParallelizer -> multi MysqlDataWriteSinkers

2. MySQL -> MySQL 全量
MysqlSnapshotExtractor -> Pipeline (with: Queue) -> Processors -> SnapshotParallelizer -> multi MysqlDataWriteSinkers

3. MySQL -> MySQL 校验
MysqlSnapshotExtractor -> Pipeline (with: Queue) -> Processors -> SnapshotParallelizer -> multi MysqlDataCheckSinkers

3.1 MySQL -> MySQL 校验，一对多
MysqlSnapshotExtractor -> Pipeline (with: Queue) -> Processors -> MultiCheckParallelizer -> multi MysqlDataCheckSinkers


4. MySQL -> MySQL 订正
MysqlCheckResultExtractor -> Pipeline (with: Queue) -> Processors -> SnapshotParallelizer ->  multi MysqlDataWriteSinkers

5. MySQL -> MySQL 复查
MysqlCheckResultExtractor -> Pipeline (with: Queue) -> Processors -> SnapshotParallelizer ->  multi MysqlDataCheckSinkers



6. MySQL -> MQ 全量
MysqlSnapshotExtractor -> Pipeline (with: Queue) -> Processors -> SnapshotParallelizer -> MqDataWriteSinker

7. MySQL -> MQ 增量
MysqlSnapshotExtractor -> Pipeline (with: Queue) -> Processors -> TableParallelizer -> MqDataWriteSinker



8. Mongo -> Mongo 全量
MongoSnapshotExtractor -> Pipeline (with: Queue) -> Processors -> SnapshotParallelizer -> MongoWriteSinker

9. Mongo -> Mongo 增量
MongoOplogCdcExtractor -> Pipeline (with: Queue) -> Processors -> TableParallelizer -> MongoWriteSinker
MongoStreamCdcExtractor -> Pipeline (with: Queue) -> Processors -> TableParallelizer -> MongoWriteSinker