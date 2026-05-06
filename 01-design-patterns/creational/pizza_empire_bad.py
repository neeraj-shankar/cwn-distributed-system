class PizzaStore:
    def order_pizza(self, pizza_type):
        # Every time we add a new pizza, we have to change this class!
        if pizza_type == "cheese":
            pizza = CheesePizza()
        elif pizza_type == "pepperoni":
            pizza = PepperoniPizza()
        elif pizza_type == "veggie":
            pizza = VeggiePizza()
        
        pizza.prepare()
        pizza.bake()
        pizza.cut()
        return pizza