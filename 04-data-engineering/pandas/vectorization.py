import pandas as pd
import time 
import numpy as np 

df = pd.DataFrame({'numbers': np.random.randint(0, 100, size=100000000)})

print(df.head(2))

start = time.time()

result = []
for val in df['numbers']:
    result.append(val * 2)

end = time.time()
print(f"Operation using python loop cost: {end - start}")

df['squared_numbers'] = result
print(df.head())

# Vector way 

start = time.time()
df['squared_vector'] = df['numbers'] * 2
end = time.time()
print(f"Operation cost using vectorization: {end-start}")
print(df.head(5))

# Categorization using where
df['category'] = np.where(df['numbers'] > 50, 'High', 'Low')
print(df.head())