# Pandas 
Pandas is a high-performance, in-memory data manipulation library built on top of NumPy, designed for tabular and time-series data.

## 1. Core Data Structures

### 1. Series
A one-dimensional labeled array. Think of it as a single column in an Excel sheet or a fancy Python list where every element has a specific "index" (label).

```python
import pandas as pd

s = pd.Series([10, 20, 30], index=['a', 'b', 'c'])

# Internally: NumPy array + index
```

### 2. DataFrame (2D)
This is the powerhouse. It’s a two-dimensional, size-mutable, and potentially heterogeneous tabular data structure. Think of it as a programmed version of an Excel spreadsheet or a SQL table.

```python
df = pd.DataFrame({
    "name": ["A", "B", "C"],
    "age": [25, 30, 35]
})
```

## 2. Data Loading and I/O
Pandas is famous for its ability to "speak" many languages. You can pull data from almost anywhere with a single line of code:

- **`pd.read_csv() / pd.read_excel()`**
- **`pd.read_sql()`** (Great for backend integration)
- **`pd.read_json()`**
- **`pd.read_parquet()`** (High-performance storage)

## 3. Selection and Indexing
Getting data out of a DataFrame is slightly different than a standard Python list. You’ll primarily use:

- **`.iloc[]:`** Integer-based indexing (find the 5th row).

- **`.loc[]:`** Label-based indexing (find the row labeled "2026-05-01").

- **Boolean Indexing:** Filtering data based on conditions, e.g., `df[df['age'] > 25`].
---

## 4. Data Cleaning (The "Real" Work)

- **Handling Missing Data:** Use `.fillna()` to plug holes or `.dropna()` to remove them.

- **Duplicates:** `.drop_duplicates()` is your best friend.

- **Data Type Conversion:** Using `.astype()` to ensure your "numbers" aren't actually being treated as "strings."
---

## 5. Grouping and Aggregation (Split-Apply-Combine)
This is where the magic happens for data analysis. It follows a three-step logic:

1. Split the data into groups based on some criteria (e.g., group by "City").
2. Apply a function (e.g., calculate the "mean" salary).
3. Combine the results into a new structure.
---

## 6. Merging and Joining
Pandas allows you to combine different DataFrames using:

- **`merge():`** For SQL-style joins (Inner, Outer, Left, Right).
- **`concat():`** For simply stacking DataFrames on top of each other or side-by-side.

## 7. Vectorization
This is a mental shift from standard Python. Instead of writing for loops to iterate over rows (which is very slow in Pandas), you apply operations to the entire column at once.

- **Slow:** Loop through every row and add 10.
- **Fast (Pandas Way):** `df['column']` = `df['column']` + 10.

### The Internal Mechanics: Why Loops are Slow
In standard Python, a list is an array of pointers to objects. When you loop through a list to add numbers:

- **Type Checking:** Python checks the type of every single element in every iteration (is this an int? a float?).
- **Function Overhead:** It looks up the addition operator for that specific type.
- **Bytecode Interpretation:** The Python interpreter has to execute the loop logic step-by-step.

This is known as Boxing. Every number is **"boxed"** in a heavy Python object.

### How Vectorization Works
Vectorization shifts these operations from the Python interpreter to **compiled C** and **C++ code**.

- **Homogeneous Data:** Pandas (via NumPy) stores data in contiguous memory blocks of a single type (e.g., all 64-bit integers).

- **SIMD (Single Instruction, Multiple Data):** Modern CPUs have instructions that can perform the same operation on multiple data points simultaneously. Instead of adding a + b, the CPU adds four or eight pairs of numbers in a single clock cycle.

- **No "Boxing":** Since the data types are known upfront, there is no type-checking during the operation.
---

## Common Methods in Pandas

### 1. `iterrows()`: The Row-by-Row Iterator
- `iterrows()` is a generator that yields both the index and a **Series** object for every row in the DataFrame.

#### The Internal Mechanism
- When you call iterrows(), Pandas has to:
- Package the current row into a new Pandas Series.
- Handle data type conversions (often forcing different types into a general object type to fit the Series).
- Yield the (index, Series) tuple.

#### Why it's slow:
The overhead of creating a new Series object for every single row is massive. If you have 1 million rows, you are creating 1 million objects. This is almost never the right tool for mathematical calculations.

### 2. `apply()`: The "Better" Loop
- `apply()` allows you to pass a function and apply it along an axis of the DataFrame.

- The Two Modes:
    1. axis=0 (Default): Applies the function to each column. This is often quite fast because it treats the column as a single unit.
    2. axis=1: Applies the function to each row.