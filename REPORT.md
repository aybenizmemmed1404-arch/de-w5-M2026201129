# Həftə 5 hesabatı

Ad, soyad: Aybəniz Məmmədova | Tələbə ID: 2026201129 | Qrup: M656a1

## Mühit
- Platforma: Google Colab, local[*] rejimi
- Nüvə sayı: 2
- RAM: 12 GB (12Gi total, 10Gi available)
- SparkSession adı: w5_2026201129

## 1. Hazırlıq
- Sətir sayı: 5 132 534
- Partition sayı: 3 (hər Parquet faylı bir partition)
- Sxem: trip_id long, pickup_ts timestamp_ntz, pickup_zone long,
  distance_km double, fare double, payment string
- zones: zone_id integer, district string

## 2. Təmizləmə
| Problem | Say | Qayda |
|---|---|---|
| Mənfi fare | 10 289 | Silindi: məbləğ mənfi ola bilməz |
| Sıfır/mənfi məsafə | 10 | Silindi: gediş 0 km ola bilməz |
| Null sətir | 0 | Əməliyyat lazım deyil |
| Təkrar trip_id | 0 | Əməliyyat lazım deyil |
| payment yazılışı (`CARD `, `card`) | 1 283 749 + 1 282 676 | `trim` + `lower`, nəticədə `card` |

Təmizdən sonra: 5 122 235 sətir (10 299 silindi). Python UDF istifadə olunmayıb.

## 3. Join və aqreqasiya
Zonalar `broadcast(zones)` ilə əlavə edildi, rayon × gün üzrə gediş sayı,
gəlir və orta məsafə hesablandı. Eyni sorğu Spark SQL ilə də yazıldı,
nəticələr eynidir (`subtract` ilə yoxlanıldı: True).

| Variant | Join tipi | Müddət |
|---|---|---|
| Broadcast | BroadcastHashJoin | 5.03 san |
| Broadcast-sız | SortMergeJoin | 24.54 san |

**İzah:** zonalar cədvəli kiçikdir (129 sətir), ona görə hər nüvəyə kopyalanır
və böyük trips cədvəli shuffle edilmir. SortMergeJoin-də hər iki tərəf
`Exchange` və `Sort` mərhələlərindən keçir. Broadcast-sız ölçmədə AQE də
söndürülmüşdü, ona görə fərqin bir hissəsi AQE-dən ola bilər.

## 4. Skew
**Hot zona:** 26 — 2 786 373 sətir, təmizlənmiş datanın **54.4%**-i.
Digər zonaların hər birində təxminən 18 500 sətir var.

**Partition paylanması** (`repartition(8, "pickup_zone")` + `spark_partition_id()`):
| Partition | Sətir |
|---|---|
| 0 | 3 041 984 (59.4%) |
| qalan 7 | 219 367 – 365 653 (orta ~297 000) |

Bir task digərlərindən təxminən 10 dəfə çox iş görür. Spark UI-a telefondan
çıxış olmadığı üçün task yükünün paylanması bu rəqəmlərlə göstərilib.

**Salting** (SALT=8, iki mərhələli aqreqasiya):
| Variant | Müddət |
|---|---|
| Adi groupBy | 1.14 san |
| Salting | 1.74 san |

Nəticələr eynidir (`subtract` hər iki istiqamətdə: True).

**İzah:** `count()` kimi aqreqasiyalarda Spark shuffle-dan əvvəl hər partition-da
qismən toplayır, ona görə hot zona shuffle-a az sətir kimi gedir və adi groupBy
artıq tez işləyir. Salting əlavə mərhələ əlavə etdiyi üçün bu data və bu
əməliyyat üçün faydasız oldu. Skew əsasən qismən toplamanın mümkün olmadığı
əməliyyatlarda (məsələn, broadcast-sız join) ziyan verir.
## 5. Performans parametrləri
Ölçmələr 2 nüvəli Colab maşınında aparıldı (AQE söndürülü, istilik run-ı
ölçülmədən sonra).

| Parametr | Müddət |
|---|---|
| shuffle.partitions = 200 | 2.59 san |
| shuffle.partitions = 8 | 1.2 san |

| Variant (2 aqreqasiya, eyni DataFrame) | Müddət |
|---|---|
| Cache-siz | 6.53 san |
| Cache doldurma | 17.92 san |
| Cache ilə | 11.53 san |

**İzah:** 2 nüvədə 200 partition 200 kiçik task deməkdir, planlaşdırma xərci
işdən çoxdur, 8 partition 2.2 dəfə sürətlidir. Cache bu datada faydasız oldu:
doldurma 17.92 san çəkdi, cache ilə cəmi (29.45 san) cache-sizdən (6.53 san)
yavaşdır. Səbəb: Parquet yalnız lazım olan sütunları sürətlə oxuyur, cache isə
bütün sütunları yaddaşa yığır. Driver yaddaşı standart 1 GB-dır
(`spark.driver.memory` təyin edilməyib), bu da cache üçün kiçikdir;
yavaşlığın əsas səbəbi çox güman ki, budur. Cache yalnız eyni DataFrame çox
dəfə və bahalı hesablamadan sonra istifadə olunanda sərfəlidir.
## 6. Data lake
Nəticə `partitionBy("day")` ilə Parquet kimi yazıldı (28.55 san).
- Qovluq sayı: **84** (3 ay × 28 gün; generator hər ayın yalnız ilk 28 gününü yaradır)
- Fayl sayı: **84** (hər gün qovluğunda 1 fayl)

**Partition pruning:** bir günü filtrləyən sorğunun (`day = 2026-02-10`)
planında `PartitionFilters: [isnotnull(day), (day = 2026-02-10)]` görünür,
yəni yalnız 1 qovluq oxunur, qalan 83 oxunmur. `ReadSchema` yalnız
`pickup_zone` sütununu göstərir. Sorğu müddəti: 0.95 san.

**Spark, yoxsa DuckDB?** Eyni aqreqasiya (zona üzrə say və gəlir, təmizləmə
şərtləri ilə) hər ikisində icra edildi:

| Alət | Müddət |
|---|---|
| DuckDB | 0.62 san |
| Spark | 4.16 san |

Nəticələr uyğundur (zona 26: 2 786 373 gediş). **Bu data üçün Spark lazım
deyildi, DuckDB kifayət edərdi.** Data (~5 milyon sətir, 3 Parquet faylı)
bir maşının yaddaşına sığır və DuckDB onu tək proses kimi, JVM və shuffle
xərci olmadan emal edir. Spark üstünlüyü data bir maşına sığmayanda,
klasterdə paylanmış emal lazım olanda və ya mövcud Spark ekosistemi ilə
inteqrasiya tələb olunanda verir. Qeyd: DuckDB əvvəl işlədiyi üçün fayllar
OS cache-ində idi, bu Spark-a az da olsa üstünlük verdi.
## Əlavə alətlər
- `F.spark_partition_id()`: partition-lara paylanmanı rəqəmlə göstərdi,
  bir partition-da sətirlərin 59.4%-nin olduğunu gördüm.
- `setJobDescription()`: hər addıma ad verdim ki, Spark-ın job siyahısında
  hansı job-un nə olduğu bilinsin.
- DuckDB ilə müqayisə: "böyük data"-nın bir maşın üçün nə qədər böyük
  olduğunu göstərdi, 5 milyon sətir DuckDB üçün 0.62 san idi.
