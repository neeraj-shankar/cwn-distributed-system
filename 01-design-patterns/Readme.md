# Design Patterns

## The Foundations (The "Why")

## Object Oriented Programming

### The Standard Model: The 4 Pillars
Most textbooks and interviews will stick to the "Big Four." In this view, they are treated as four equal legs of a table:

1. **Encapsulation:** Hiding internal state and requiring all interaction to be performed through well-defined methods (private variables + public getters/setters).

2. **Abstraction:** Hiding complex implementation details and showing only the necessary features of an object.

3. **Inheritance:** Creating new classes that reuse, extend, and modify the behavior defined in other classes.

4. **Polymorphism:** Allowing different classes to be treated as instances of the same class through the same interface (e.g., a Circle and Square both responding to a .draw() command).

### Your Perspective: Abstraction as the "Roof"
There is a strong argument—often favored by senior architects—that Abstraction is the end goal, and the other three are the mechanisms used to reach it.

Think of it like this: The whole point of OOP is to manage complexity. We manage complexity by creating "Abstractions."

#### How the pillars support Abstraction:
1. **Encapsulation** achieves abstraction by hiding the data complexity. You don't need to know how the engine manages fuel; you just need the ignite() method.

2. **Inheritance** achieves abstraction by categorizing objects into hierarchies. You can interact with a Truck as a generic Vehicle.

3. **Polymorphism** achieves abstraction by hiding type complexity. You don't care if it's a LaserPrinter or an InkjetPrinter; you just call .print().

```python
from abc import ABC, abstractmethod

# PILLAR 1: ABSTRACTION
# We define a "Contract". The rest of the app only sees this interface.
class PaymentMethod(ABC):
    @abstractmethod
    def pay(self, amount):
        pass

# PILLAR 2: ENCAPSULATION
# The "CreditCard" class hides its internal logic and sensitive data.
class CreditCard(PaymentMethod):
    def __init__(self, number, cvv):
        self.__number = number  # Private variable (__ hides it)
        self.__cvv = cvv

    def pay(self, amount):
        self.__validate()
        print(f"Paid ${amount} using Card ending in {self.__number[-4:]}")

    def __validate(self): # Internal complexity hidden from the user
        print("Authorizing with bank...")

# PILLAR 3: INHERITANCE
# PayPal "is-a" PaymentMethod. It reuses the structure of the base class.
class PayPal(PaymentMethod):
    def __init__(self, email):
        self.email = email

    def pay(self, amount):
        print(f"Paid ${amount} via PayPal account: {self.email}")

# PILLAR 4: POLYMORPHISM
# The function below doesn't care if it gets a CC or PayPal. 
# It treats them as the same "type" (PaymentMethod).
def checkout(payment_provider, total):
    payment_provider.pay(total)

# Execution
my_card = CreditCard("123456789", "123")
checkout(my_card, 50)
```

#### Key points:
- **Maintainability:** If you need to add "Crypto" payments, you just create a new class. You don't touch the checkout function. (This is the Open/Closed Principle).

- **Security:** Because of Encapsulation, the checkout function can't accidentally change the cvv or the card number. It doesn't even have access to them.

- **Simplicity:** The person writing the checkout logic only needs to know one thing: .pay(). That is the power of Abstraction.


## **Creational Patterns** (Object Birth)

- These patterns deal with object creation mechanisms, trying to create objects in a manner suitable to the situation.
- Creational patterns provide a layer of abstraction between the client and the actual objects being created.

### 1. The Singleton:
It is a Creational Pattern that addresses two specific problems simultaneously:

1. **Ensure a class has only one instance:** Useful for resources that are inherently singular (like a file system or a database connection pool).
2. **Provide a global access point:** Allows any part of the program to access that single instance without passing it through every constructor.

1. **Real-world use case:** A Database Connection Pool or a Logger. You don't want 50 different loggers writing to the same file at once; you want one coordinator.

2. **The Catch:** It's often called an **"Anti-pattern"** if overused because it introduces global state, which can make unit testing a nightmare.

### 2. The Factory Method (The "Virtual Constructor")
Instead of the client calling `new Dog()` or `new Cat()`, the client calls a `createAnimal()` method. The "Factory" decides which object to hand back.

- **Problem it solves:** Imagine you have a Logistics app. Initially, you only handle Trucks. Suddenly, you need to handle Ships. If your code is littered with Truck objects, you have to rewrite everything.

### 3. The Builder (The "Step-by-Step")
The Builder pattern is used for creating complex objects that require many steps or have dozens of optional parameters.

- **Problem it solves:** The "Telescoping Constructor" disaster. User(name, email, age, address, phone, occupation, bio...) — it's impossible to remember the order, and half the fields might be null.

- **The Solution:** You create the object piece by piece. User.builder().setName("Alex").setEmail("a@b.com").build();

### Pro-Tip: The "Simple Factory" vs "Factory Method"
A lot of people get these confused.

- A **Simple Factory** is just a class with a big `switch` statement that returns different objects.

- The **Factory Method** uses inheritance. The base class defines the method, and subclasses override it to change the type of object created. It's much more flexible for large systems.