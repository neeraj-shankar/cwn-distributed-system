class Pizza:
    def prepare(self): print("Preparing...")
    def bake(self): print("Baking...")
    def cut(self): print("Cutting...")

class CheesePizza(Pizza): pass
class PepperoniPizza(Pizza): pass

# --- YOUR WORK BELOW ---

class PizzaFactory:
    # Logic to create the right pizza goes here
    pass

class PizzaStore:
    # Use the factory here
    pass