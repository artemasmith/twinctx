# Контракты TwinCtx

[Канонический комплект хранится в artemasmith/Artharness](https://github.com/artemasmith/Artharness/blob/main/docs/aitwin/TWINCTX-SPECS.md).
Подкаталоги `changes/` повторяют документы Artharness для локальной трассировки и приёмки. Изменения требований сначала вносятся в Artharness. Для проверки укажите путь к его рабочему дереву.

```sh
for change in openspec/changes/add-*; do
  diff -qr "$change" "${ARTHARNESS_ROOT:?}/$change" || exit 1
done
```
