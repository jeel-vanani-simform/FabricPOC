# Fabric notebook source
# METADATA ********************
# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # sample_for_the_science
# Quick Monte Carlo demo: estimate pi by throwing random darts at a unit square
# and counting how many land inside the inscribed circle.

# CELL ********************

import random
import matplotlib.pyplot as plt

trials = 10000
hits = sum(1 for _ in range(trials) if random.random() ** 2 + random.random() ** 2 <= 1)
pi_estimate = 4 * hits / trials

print(f"pi estimated from {trials} Monte Carlo darts: {pi_estimate}")

plt.figure(figsize=(4, 4))
xs = [random.random() for _ in range(500)]
ys = [random.random() for _ in range(500)]
colors = ["tab:blue" if x**2 + y**2 <= 1 else "tab:red" for x, y in zip(xs, ys)]
plt.scatter(xs, ys, c=colors, s=8)
plt.title("Monte Carlo pi estimation")
plt.show()
