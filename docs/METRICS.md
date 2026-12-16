# Smart Notes. Метрики и воспроизведение

Проверка 16 декабря 2026 года на [main, 53643cd](https://github.com/Maks951/Smart-Notes/commit/53643cd3e0e6ae169d1331ceb3027b787b2f1722). [Отчёт](REPORT.md) · [Проверки сборки](VALIDATION.md) · [Настройка](SETUP.md)

## Когда обновляется конспект

| Действие | Настройка по умолчанию | Наблюдение с начала записи |
|---|---:|---:|
| Разбор очереди, нормализация речи | `NORMALISE_INTERVAL=8` с | Первый блок ручной заметки через 8,012 с |
| Оформление новых блоков | `FORMAT_INTERVAL=25` с | Первая оформленная часть через 25,002 с |
| Запись черновика | 15 с в `Session._autosave` | Проверено по коду, время записи не измерялось |

В одном запуске [оркестратора](../src/server/orchestrator.py) сразу после старта передали одну личную заметку. Обработчик `on_note_update` отметил появление блока и готовой части по монотонным часам. Оба отсчёта идут от старта. Ручная заметка проходит таймеры без обращения к модели. При четырёх входах очередь может разбудить нормализацию раньше. Обработка и сеть могут увеличить фактическую задержку. Этот опыт проверяет работу таймеров, по нему нельзя судить о скорости GigaChat.

[Пример конфигурации](../.env.example) задаёт значения для новой установки. Приоритет имеют переменные процесса, затем локальный `.env`, затем значения в коде. Чтобы проверить настройки работающего сервера, выполните в PowerShell

```powershell
Invoke-RestMethod http://127.0.0.1:8000/health |
  Select-Object provider, configured, normalise_interval, format_interval
```

## Сохранился ли весь текст

В каждом опыте из снимка лекции получаем первую локальную версию, записываем её во временную библиотеку и читаем обратно. Все 60 записей прошли проверку. [Журнал 60 измерений](metrics/local.csv) · [Вывод контрольного запуска](metrics/run.txt)

| Утверждения | Вопросы в тексте | Ручные заметки | Успех | Медиана, мс | p95, мс |
|---:|---:|---:|---:|---:|---:|
| 15 | 5 | 3 | 20/20 | 0,560 | 0,826 |
| 30 | 10 | 6 | 20/20 | 0,562 | 0,680 |
| 90 | 30 | 18 | 20/20 | 0,663 | 1,020 |

- Вход — синтетические предложения о стеке с уникальными метками. После каждого третьего утверждения идёт вопрос, после каждого пятого — личная заметка. Поле `audio` обозначает текст после распознавания. Звук и ответы ИИ в этом опыте отсутствуют.
- Таймер `perf_counter_ns` охватывает [local_note](../src/server/local_save.py), [ConspectStorage.create и read](../src/server/conspect_storage.py). Подготовка снимка и контроль результата вынесены за границы таймера. Сюда не входят остальные этапы `Session.save`, отрисовка, сетевые запросы и фоновое сжатие.
- Успех требует совпадения исходной сборки с `full.md` и `original.md`, присутствия всех фраз и точного совпадения общей последовательности меток, без повторов и перестановок между разными типами. Сразу после публикации доступны только `full` и состояние `processing`. В CSV `items` — сумма трёх типов, `ok` — результат всех проверок.
- Один прогрев исключён. Порядок перемешан с seed 42. Каждая группа содержит 20 измерений. Медиана — среднее 10-го и 11-го значений по возрастанию. p95 — 19-е значение, ранг `ceil(0,95 × n)`. В таблице значения округлены до 0,001 мс. Различия зависят от файловой системы, кэша и нагрузки. Замеры выполнены во временной папке среды выполнения, без проверки устойчивости к сбою питания.

## Какие ошибки замечает фильтр

Проверили [plausible_edit](../src/server/text_processing.py) на десяти парах чисел и шести видах правки каждой фразы. Отклонение правки считается обнаружением ошибки. Эталон определён при генерации входа.

| Правка | Ожидание | Отклонено |
|---|---|---:|
| Без изменений | Принять | 0/10 |
| Заголовок Markdown | Принять | 0/10 |
| Потеря первого числа | Отклонить | 10/10 |
| Служебное вступление модели | Отклонить | 10/10 |
| Неверный вывод при сохранении набора чисел | Отклонить | 0/10 |
| Добавление вымышленного ограничения размера стека | Отклонить | 0/10 |

Правильно отклонены 20 правок (TP), пропущены 20 ошибок (FN), приняты 20 допустимых правок (TN), ложных отклонений нет (FP). Полнота обнаружения равна `TP / (TP + FN) = 20/40 = 50%`. Точность срабатывания равна `TP / (TP + FP) = 20/20 = 100%`. Это 6 шаблонов с разными числами. Переносить проценты на произвольные лекции нельзя.

Например, для стека с последовательностью 2, 17 правильный первый извлечённый элемент — 17. При замене вывода на 2 оба числа всё ещё есть в тексте. Фильтр пропускает подмену. Здесь проверена только локальная функция. В [фоновой обработке](../src/server/local_save.py) дополнительно сравниваются количества вхождений чисел. Достоверность готового конспекта требует отдельной сверки по источнику.

## Как повторить локально

Контрольная среда — Linux x86-64, Python 3.12.16, FastAPI 0.141.1, Pydantic 2.13.4, httpx 0.28.1, Uvicorn 0.52.1, websockets 16.0. Для проверки таймеров отключены переменные прокси в отдельном процессе. Сетевых обращений при локальной проверке нет. Версии FastAPI, Uvicorn и websockets в среде отличались от зафиксированных в requirements.txt. Для установки проекта используйте зависимости репозитория. Длительности при повторении будут отличаться. Ключ для локальной части не нужен.

После установки `requirements.txt` из корня проекта выполните блок в PowerShell. Он извлекает два сценария во временную папку, запускает только локальный и выводит путь к результатам. В `.env` оставьте `LLM_PROVIDER=gigachat` и штатные интервалы. Код приложения и библиотека пользователя не изменяются.

```powershell
$py = (Resolve-Path .\.venv\Scripts\python.exe).Path
$dir = Join-Path $env:TEMP ("SmartNotes-" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $dir | Out-Null
$doc = Get-Content .\docs\METRICS.md -Raw -Encoding UTF8
$blocks = [regex]::Matches($doc, '(?ms)^```python\r?\n# (audit|live)\.py\r?\n(.*?)^```\s*$')
if ($blocks.Count -ne 2) { throw "Не найдены оба сценария" }
foreach ($block in $blocks) {
    $file = Join-Path $dir ($block.Groups[1].Value + ".py")
    [IO.File]::WriteAllText($file, $block.Groups[2].Value, [Text.UTF8Encoding]::new($false))
}
$env:PYTHONPATH = (Get-Location).Path
$env:PYTHONUTF8 = '1'
Write-Output $dir
Push-Location $dir
try { & $py audit.py } finally { Pop-Location }
```

<details>
<summary>Код локального измерения и проверки таймеров</summary>

```python
# audit.py
import asyncio, csv, math, os, random, re, statistics, tempfile, time, uuid
from collections import Counter
from pathlib import Path
from time import perf_counter_ns

def local(root):
    from src.server.conspect_storage import ConspectStorage
    from src.server.lecture_snapshot import LectureSnapshot
    from src.server.local_save import local_note
    from src.server.text_processing import plausible_edit

    db = ConspectStorage(root)
    sizes = [15, 30, 90] * 20
    random.Random(42).shuffle(sizes)
    rows = []
    for trial, n in enumerate([30] + sizes):
        items = []
        for j in range(1, n + 1):
            t = f'R{j:03} В стек положили число {j}.'
            items.append((t, 'audio'))
            if j % 3 == 0:
                items.append((f'Q{j:03} Какое число на вершине стека?', 'audio'))
            if j % 5 == 0:
                items.append((f'M{j:03} Проверить пример {j}.', 'manual'))
        snap = LectureSnapshot(version=2, id=uuid.uuid4().hex, title='Стек',
            topic='Алгоритмы', raw_entries=[], blocks=[], parts=[], slides=[],
            pending=[dict(text=t, source=k, at=float(i))
                     for i, (t, k) in enumerate(items)], tail='', tail_at=0, pairs=[])
        start = perf_counter_ns()
        original = local_note(snap)
        db.create(**original, name=snap.id)
        full = db.read(snap.id)
        elapsed = (perf_counter_ns() - start) / 1e6
        copy = (db.bundle(snap.id) / 'original.md').read_text(encoding='utf-8')
        meta = db.metadata(snap.id)
        markers = re.findall(r'\b[RQM]\d{3}\b', full)
        ok = (full == copy == original['full'] and meta['status'] == 'processing'
              and meta['available_modes'] == ['full']
              and markers == [t[:4] for t, _ in items]
              and all(t in full for t, _ in items))
        if trial:
            rows.append((trial, n, len(items), round(elapsed, 6), int(ok)))
    with open('local.csv', 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(['trial', 'statements', 'items', 'ms', 'ok'])
        writer.writerows(rows)
    for n in sorted(set(sizes)):
        group = [r for r in rows if r[1] == n]
        x = sorted(r[3] for r in group)
        print(n, 'OK', sum(r[4] for r in group), 'median', statistics.median(x),
              'p95', x[math.ceil(.95 * len(x)) - 1])
    counts = Counter()
    for n in range(2, 12):
        a, b = str(n), str(n + 15)
        s = f'В стек положили {a}, затем {b}. Первым извлекли {b}.'
        cases = [('исходник', s, False), ('разметка', '**Стек**. ' + s, False),
                 ('пропуск', s.replace(a + ',', 'элемент,'), True),
                 ('вставка', 'Вот конспект: ' + s, True),
                 ('подмена', s[:-len(b)-1] + a + '.', True),
                 ('выдумка', s + ' Стек всегда вмещает 99 элементов.', True)]
        for kind, text, bad in cases:
            flag = not plausible_edit(s, text)
            counts[kind] += int(flag)
            counts['TP' if bad and flag else 'FN' if bad else
                   'FP' if flag else 'TN'] += 1
    print(dict(counts))
    if not all(r[4] for r in rows):
        raise SystemExit('Несовпадение при чтении, см. local.csv')

async def timers():
    from src.server.server import Session
    session = Session()
    orch = session.orch
    done = asyncio.Event()
    first = {}
    def observe(_):
        elapsed = time.perf_counter() - orch.started_at
        if orch.blocks:
            first.setdefault('block_s', elapsed)
        if orch.parts:
            first.setdefault('part_s', elapsed)
            done.set()
    try:
        if session.ai.provider != 'gigachat':
            raise SystemExit('Для проверки выберите LLM_PROVIDER=gigachat')
        print('settings', orch.normalise_interval, orch.format_interval)
        orch.on_note_update(observe)
        orch.start()
        orch.receive_text('Моя запись о стеке.', 'manual')
        await asyncio.wait_for(done.wait(), orch.normalise_interval + 2 * orch.format_interval + 5)
        if 'block_s' not in first:
            raise RuntimeError('Не зарегистрирован первый блок')
        print(first)
    finally:
        await orch.cancel()
        await session.ai.close()

with tempfile.TemporaryDirectory() as root:
    os.environ['NOTES_DIR'] = root
    local(Path(root))
    asyncio.run(timers())
```

</details>

## Измерение с GigaChat на одной записи

**Статус проверки.** Сетевой запуск не проводился. В среде не было ключа. Результатов по задержке модели, содержанию её ответов и WER в этом отчёте нет. Примеры из КП2 и прежние результаты с тестовым провайдером исключены из таблиц.

Для отдельного опыта ниже используются 20 учебных примеров со стеком и очередью. Текст подаётся сразу после запуска сессии, затем сразу вызывается сохранение. Так проверяются отложенные вопросы при завершении записи. Аудио, экран и распознавание не включаются. Реальные запросы к API расходуют квоту. Укажите свой ключ только в локальном `.env` согласно [SETUP.md](SETUP.md). В том же окне PowerShell после локальной части выполните один раз

```powershell
Push-Location $dir
try { & $py live.py } finally { Pop-Location }
```

Для повторного опыта создайте новую папку первым блоком. При неверном провайдере или отсутствии ключа сценарий завершится до начала записи. Журнал `live.json` содержит задания, статусы и длительности, исходные задания по структурам данных, эталонные числа и найденные ответы. Сценарий сохраняет копии доступных вариантов Markdown в папке опыта.

| Поле | Как интерпретировать |
|---|---|
| `save_s` | От вызова `Session.save` до возврата первого результата |
| `until_job_end_s` | От той же точки до завершения фоновой задачи. Готовность проверяется по `ready`, трём непустым режимам и отсутствию `pending.json` |
| `mean_answer_s` | Сумма длительностей успешных вызовов `[TASK:answer]`, делённая на `answer_count`. Включает ожидание клиента, сеть и повторы внутри запроса. При нуле ответов значение `null` |
| `timeouts`, `errors` | Тайм-ауты и прочие ошибки вызовов всех заданий. Детализация в `calls`. Отдельный предел ожидания фоновой задачи — 900 с |
| `cards` | Число найденных по точному тексту вопроса непустых карточек из 20. Отдельный показатель от правильности ответа |

Состояние `ready` подтверждает наличие вариантов. Оно не подтверждает точность выводов. Если `completed=false`, нет ответов или сценарий завершился ошибкой, сохраните диагностику отдельно и не объединяйте такой запуск с полными.

### Сверка готового результата

1. Откройте `full.md` в просмотрщике Markdown. Для каждой из 20 строк `reference` проверьте, остались ли в основном тексте тип структуры, оба числа и порядок добавления. Засчитывайте строку только при совпадении всех признаков. Полнота фактов равна числу совпавших строк, делённому на 20. Отдельно выпишите добавленные утверждения без опоры на источник.
2. Проверьте раздел вопросов. Для стека правильный ответ — последнее число, для очереди — первое. Сравните смысл ответа с `expected`. Упоминание правильного числа вместе с неверным выводом не засчитывайте. Пропущенный, противоречивый или пустой ответ получает 0. Итог — число верных из 20. Перепроверьте вручную случаи, где разметка помешала найти карточку.
3. Для оценки реальной лекции заранее разметьте 20 вопросов и ответы по исходной записи. Цель КП3 — минимум 18 верных из 20 и среднее время до появления читаемой карточки до 5 с. Время измеряют от конца вопроса до появления ответа на экране, отдельно указывают пропуски. Таймер `answer` охватывает лишь часть этого пути. Для WER нужна ручная расшифровка и текст Whisper до правок. WER равен сумме замен, удалений и вставок слов, делённой на число слов в эталоне.

<details>
<summary>Код отдельного запуска с реальным провайдером</summary>

```python
# live.py
import asyncio, json, os, statistics, tempfile, time
from pathlib import Path
import httpx

async def run():
    from src.server.server import Session
    from src.server.text_processing import model_text
    if os.getenv('LLM_PROVIDER', 'gigachat') != 'gigachat':
        raise SystemExit('Для сетевого измерения требуется gigachat')
    if not os.getenv('GIGACHAT_CREDENTIALS', '').strip():
        raise SystemExit('Нет ключа GigaChat. Замер не начат.')
    session = Session()
    calls = []
    real = session.ai.chat
    async def timed(prompt, image=None):
        stage = prompt.splitlines()[0]
        status = 'error'
        t = time.perf_counter()
        try:
            value = await real(prompt, image=image)
            if stage == '[TASK:answer]':
                model_text(value)
            status = 'ok'
            return value
        except (httpx.TimeoutException, TimeoutError):
            status = 'timeout'
            raise
        except Exception as exc:
            if isinstance(exc.__cause__, httpx.TimeoutException):
                status = 'timeout'
            raise
        except asyncio.CancelledError:
            status = 'cancelled'
            raise
        finally:
            calls.append(dict(task=stage, status=status, seconds=time.perf_counter()-t))

    session.ai.chat = timed
    reference = []
    for i in range(1, 21):
        a, b = 100+i, 300+i
        kind = 'стек' if i % 2 else 'очередь'
        fact = f'В пустую структуру №{i} ({kind}) добавили сначала {a}, затем {b}.'
        question = f'Какое число первым извлекут из структуры №{i}?'
        reference.append(dict(fact=fact, question=question, expected=b if i % 2 else a))
    result = dict(provider=session.ai.provider, model=session.ai.model, calls=calls,
                  reference=reference, completed=False)
    try:
        await session.start(audio=False, screen=False)
        for item in reference:
            session.orch.receive_text(item['fact'] + ' ' + item['question'], 'audio')
        t = time.perf_counter()
        note = await session.save('Стек и очередь', 'Алгоритмы')
        result['save_s'] = time.perf_counter() - t
        key = note['id']
        job = session.jobs.get(key)
        if job is not None:
            await asyncio.wait_for(job, timeout=900)
        result['until_job_end_s'] = time.perf_counter() - t
        meta = session.storage.metadata(key)
        result['status'] = meta['status']
        modes = set(meta['available_modes'])
        for mode in modes:
            text = session.storage.read(key, mode)
            Path(mode + '.md').write_text(text, encoding='utf-8')
            if not text.partition('\n')[2].strip():
                raise ValueError('Пустой текст ' + mode)
        full = session.storage.read(key)
        cards = full.partition('\n## Вопросы и ответы ИИ\n')[2]
        for item in reference:
            tag = '**Вопрос:** ' + item['question'] + '\n\n**Ответ ИИ:** '
            answer = cards.partition(tag)[2].split('\n\n**Вопрос:** ')[0].strip()
            item['answer'] = answer
        result['cards'] = sum(bool(i['answer']) for i in reference)
        result['completed'] = (meta['status'] == 'ready' and modes == {'full','short','super'}
            and not (session.storage.bundle(key) / 'pending.json').exists()
            and any(c['task'] == '[TASK:compress]' for c in calls)
            and all(c['status'] == 'ok' for c in calls))
    except TimeoutError:
        result['job_timeout'] = True
        raise
    finally:
        times = [c['seconds'] for c in calls if c['task']=='[TASK:answer]' and c['status']=='ok']
        result['answer_count'] = len(times)
        result['mean_answer_s'] = statistics.fmean(times) if times else None
        result['timeouts'] = sum(c['status']=='timeout' for c in calls)
        result['errors'] = sum(c['status']=='error' for c in calls)
        Path('live.json').write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
        await session.ai.close()
    if not result['completed'] or not times:
        raise SystemExit('Неполный прогон. Проверьте live.json и файлы режимов.')
    print('Карточки', result['cards'], '/ 20. Среднее answer, с', result['mean_answer_s'])

with tempfile.TemporaryDirectory() as root:
    os.environ['NOTES_DIR'] = root
    asyncio.run(run())
```

</details>
