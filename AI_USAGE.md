# AI istifadəsi

Bu tapşırıqda Claude (Anthropic) köməkçi kimi istifadə olundu.

## Harada istifadə olundu
- Git/GitHub və Google Colab ilə telefondan işləmə addımları
- PySpark kodunun qaralamaları: təmizləmə, broadcast join, salting,
  shuffle.partitions və cache ölçmələri, data lake, DuckDB müqayisəsi
- REPORT.md və DECISIONS.md-nin strukturu və mətn qaralamaları

## Necə istifadə olundu
- Kodların hamısını Colab-da özüm işlətdim, bütün rəqəmlər (müddətlər,
  sətir sayları, zona payı) mənim ölçmələrimdir.
- Nəticələri (salting-in faydasız çıxması, cache-in yavaş olması)
  ölçmədən sonra hesabatda öz rəqəmlərimlə izah etdim.

## Məhdudiyyətlər
- Telefondan işlədiyim üçün Spark UI-a çıxış olmadı, task yükünün
  paylanmasını `spark_partition_id()` rəqəmləri ilə göstərdim.
