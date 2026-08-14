*This project was made as part of the 42 Beirut curriculum by lhaydar*

# Python Module 05 — Code Nexus

Abstract classes, polymorphism and plugins in Python, built up over three exercises.
Each exercise is standalone: it contains everything from the previous one plus its new part.

## Exercises

### ex0 — `data_processor.py`
The `DataProcessor` abstract base class, with `validate()` and `ingest()` left abstract,
and three concrete processors:

- `NumericProcessor` — ints and floats (booleans rejected)
- `TextProcessor` — strings
- `LogProcessor` — dicts of `str: str`

Each one accepts a single item or a list. Data is stored as `(rank, value)` pairs and
retrieved one at a time with `output()`.

### ex1 — `data_stream.py`
Adds `DataStream`, which holds registered processors and dispatches each element of a
stream to the first processor that validates it. Elements nobody accepts print an error.
`print_processors_stats()` shows the totals per processor.

### ex2 — `data_pipeline.py`
Adds export plugins through the `ExportPlugin` protocol, plus `output_pipeline(nb, plugin)`
which pulls up to `nb` items from each processor and hands them to the plugin.
Two plugins are provided: `CsvExportPlugin` and `JsonExportPlugin`.

## Running

```sh
python ex0/data_processor.py
python ex1/data_stream.py
python ex2/data_pipeline.py
```


