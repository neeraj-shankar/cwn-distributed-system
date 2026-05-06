# HLD Short notes

## Monolithic Architecture
Building an e-commerce site is the classic "battleground" for choosing between monoliths and microservices.

- In a monolith, all your business logic—Product **Catalog**, **Shopping Cart**, **User Accounts**, and **Payments—is** bundled into a single codebase and shares one unified database.

### How it looks:
- **The Code:** One giant repository (e.g., a Ruby on Rails or Node.js app).
- **Database:** A single relational database (like PostgreSQL) storing everything.
- **Deployment:** You push the entire app at once. If you change the "Returns" policy text, you have to redeploy the "Payment" system too.

### Pros & Cons:
- **Pros:** Simpler to develop, easier to test, and faster to launch initially.
- **Cons:** As the team grows, everyone steps on each other's toes. If the "Inventory" module has a memory leak, the whole site crashes.

## Microservices Architecture
In a microservices setup, the site is broken down into small, independent services that communicate via APIs or message brokers.

### How it looks: Service Breakdown

1. **Identity Service:** Handles logins/profiles.
2. **Inventory Service:** Tracks stock levels.
3. **Order Service:** Manages the checkout flow.
4. **Payment Service:** Securely talks to Stripe or PayPal.

### **Database:** 
- Each service has its own database. The Order service can’t directly "peek" into the User database.

### **API Gateway:** 
- A "front door" that takes requests from the browser and routes them to the correct service.

### Pros & Cons:
- **Pros:** You can scale only what’s busy (e.g., scale the "Search" service during Black Friday without touching "User Settings"). Teams can work independently.

- **Cons:** Extremely complex. You have to deal with network latency, data consistency (what if the payment succeeds but the order service fails?), and higher infrastructure costs.

## Pro-tip: 
- Most successful companies start as a Monolith. Once the codebase becomes too painful to manage and the traffic justifies the cost, they gradually "strangle" the monolith by peeling off features into microservices.