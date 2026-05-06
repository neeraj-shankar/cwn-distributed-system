"""
===================================================================================================

Singleton Trap
-------------------------------------------------------------------------------
Imagine two threads, Thread A and Thread B, both trying to access the Singleton for the first time.

What happens here?
-------------------------------------------------------------------------------
1. Thread 0 checks if cls._instance is None and finds it true. It enters the if block.
2. While Thread 0 is "sleeping" (simulating a context switch), Thread 1 also checks the condition. 
   Since Thread 0 hasn't assigned _instance yet, Thread 1 also enters the if block.
3. Both threads finish execution and create two distinct objects in memory. Your Singleton has failed.
"""
import time
import logging
import threading

logging.basicConfig(
    level=logging.INFO,
    format= "%(asctime)s %(levelname)s %(funcName)s %(process)d %(thread)d %(message)s"
)
class SingletonTrap:
    _instance = None

    def __new__(cls):

        if cls._instance is None:
            # Adding a slight delay to simulate a heavy initialization
            time.sleep(5)
            cls._instance = super().__new__(cls)

        return cls._instance
    
def create_singleton_objects(thread_id):
    obj = SingletonTrap()
    logging.info(f"Thread: {thread_id}, instance: {id(obj)}")


threads = []

for i in range(1, 6):

    t = threading.Thread(target=create_singleton_objects, args=(i,))
    threads.append(t)
    t.start()

for t in threads:
    t.join()


"""
===================================================================================================
Singleton Creation Fix: Double-Checked Locking
---------------------------------------------------------------------------------------------------
Why two checks?
1. The 1st check: Prevents every single call to the Singleton from needing a lock. Once the instance exists, 
    the lock is never touched again, making it very fast.
2. The Lock: Ensures only one thread can enter the "creation zone" at a time.
3. The 2nd check: Necessary because a thread might have been waiting for the lock while another thread was already 
    creating the instance. Without this second check, the waiting thread would enter and create a duplicate anyway.
"""

class Singleton():

    _myinstance = None
    _lock = threading.Lock()

    def __new__(cls):

        # Just for debugging 
        logging.info(f"Singleton instance found, return existing: {id(cls._myinstance)}")
        # First check (No locking yet for performance)
        if cls._myinstance is None:
            # Only lock if we actually think we need to create the instance
            with cls._lock:
                # Second check (Inside the lock to be safe)
                if cls._myinstance is None:
                    time.sleep(5)
                    cls._myinstance = super().__new__(cls)
                    logging.info(f"Created a new instance: {id(cls._myinstance)}")

        return cls._myinstance

def create_singletion(thread_id):
    obj = Singleton()
    logging.info(f"Thread: {thread_id}, instance: {id(obj)}")

threads = []

for i in range(1, 6):
    t = threading.Thread(target=create_singletion, args=(i, ))
    threads.append(t)
    t.start()


for t in threads:
    t.join()


"""
===================================================================================================
The Thread-Safe Metaclass Implementation: For Singleton
-----------------------------------------------------------------------------------------
In Python, a class is an instance of its metaclass. When you "call" a class (e.g., MyClass()), 
Python actually calls the __call__ method of that class's metaclass. 

By overriding __call__, we can control whether a new instance is created or an existing one is returned.
-----------------------------------------------------------------------------------------

Why this is better than __new__
-----------------------------------------------------------------------------------------
1. Separation of Concerns
-----------------------------
The business logic (like database queries) stays in DatabaseConnector, while the pattern logic 
(ensuring only one instance exists) is tucked away in SingletonMeta.

2. Cleaner Inheritance
If you use __new__, every subclass of your Singleton also becomes a Singleton by default, which can lead to 
confusing behavior. With a metaclass, the intent is explicit.

3. Handles __init__ Correctly
One major "trap" with the __new__ approach is that Python calls __init__ every time you call MyClass(), 
even if __new__ returns an existing instance. This means your object might be "re-initialized" 
(resetting variables) multiple times.

The Metaclass Fix: Because we override __call__, we control the entire process. If the instance already exists, 
we return it immediately, and __init__ is never called again.
-----------------------------------------------------------------------------------------
"""

import threading


class SingletonMeta(type):

    _instances = {}
    _lock = threading.Lock()

    def __call__(cls, *args, **kwrags):

        if cls not in cls._instances:

            with cls._lock:

                if cls not in cls._instances:
                    instance = super().__call__(*args, **kwrags)
                    cls._instances[cls] = instance

        return cls._instances[cls]

# Usage
class DatabaseConnector(metaclass=SingletonMeta):
    def __init__(self):
        self.connection_string = "postres://user:pass@localhost:5432"
        logging.info(f"Initialize database connection....")

    def query(self, sql):
        logging.info(f"Executing Query: {sql}")

# Database connector
def create_db_connection(thread_id):

    obj = DatabaseConnector()
    logging.info(f"Thread: {thread_id}, connection object: {id(obj)}")

threads = []

for i in range(1, 6):

    t = threading.Thread(target=create_db_connection, args=(i, ))
    threads.append(t)
    t.start()

for t in threads:
    t.join()