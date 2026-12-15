from featurevault import Feature, Store

s = Store()
s.register(Feature("power"))
s.write("power", [("pump", 10, 13, 20.0)])
print(s.historical("power", [("pump", 12), ("pump", 13)]))
