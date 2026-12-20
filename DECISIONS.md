# Qərar jurnalı

## Qərar 1: shuffle partition sayı
- **Seçim:** `spark.sql.shuffle.partitions = 8`
- **Rədd edilən:** standart 200
- **Səbəb:** maşında 2 nüvə var. 200 partition çoxlu kiçik task yaradır,
  planlaşdırma xərci işdən çox olur. Ölçmə: 200 ilə 2.59 san, 8 ilə 1.2 san.

## Qərar 2: join strategiyası
- **Seçim:** `broadcast(zones)` (BroadcastHashJoin)
- **Rədd edilən:** SortMergeJoin
- **Səbəb:** zonalar cədvəli cəmi 129 sətirdir, hər nüvəyə kopyalanır və
  5 milyonluq trips cədvəli shuffle olunmur. Ölçmə: 5.03 san, SortMergeJoin
  ilə 24.54 san.

## Qərar 3: data lake partition açarı
- **Seçim:** `partitionBy("day")`
- **Rədd edilən:** `partitionBy("pickup_zone")`
- **Səbəb:** sorğular günə görə filtrlənir, 84 qovluq yaranır və partition
  pruning işləyir (planda `PartitionFilters` görünür). Zona açarı ilə 129
  qovluq olardı və zona 26 datanın 54.4%-ni bir qovluğa yığardı (skew
  yaddaşda qalardı), üstəlik günə görə sorğu bütün qovluqları oxuyardı.

## Qərar 4: skew üçün salting
- **Seçim:** salting yalnız analiz və müqayisə üçün yazıldı, əsas aqreqasiyada
  istifadə olunmadı
- **Rədd edilən:** salting-i həll kimi tətbiq etmək
- **Səbəb:** `count()` shuffle-dan əvvəl qismən toplanır, adi groupBy 1.14 san,
  salting 1.74 san, yəni bu data və əməliyyat üçün faydasız oldu.
