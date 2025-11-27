from faker import Faker
from datetime import datetime, timedelta
import random
import uuid

fake = Faker()

class EcommerceDataGenerator:
    def __init__(self):
        self.orders = []
        self.order_id_counter = 1
        self.start_date = datetime(2024, 1, 1)
        
    def generate_order(self, order_date=None):
        if order_date is None:
            order_date = datetime.now()
            
        order_id = self.order_id_counter
        self.order_id_counter += 1
        
        num_items = random.randint(1, 5)
        items = []
        total_amount = 0
        
        for _ in range(num_items):
            product_id = random.randint(1, 100)
            quantity = random.randint(1, 3)
            unit_price = round(random.uniform(10, 500), 2)
            subtotal = round(quantity * unit_price, 2)
            total_amount += subtotal
            
            items.append({
                "product_id": product_id,
                "product_name": fake.commerce_product_name(),
                "category": random.choice(["Electronics", "Clothing", "Home", "Books", "Sports"]),
                "quantity": quantity,
                "unit_price": unit_price,
                "subtotal": subtotal
            })
        
        order = {
            "order_id": order_id,
            "customer_id": random.randint(1, 1000),
            "customer_name": fake.name(),
            "customer_email": fake.email(),
            "order_date": order_date.isoformat(),
            "order_status": random.choice(["pending", "processing", "shipped", "delivered", "cancelled"]),
            "payment_method": random.choice(["credit_card", "debit_card", "paypal", "cash_on_delivery"]),
            "shipping_address": {
                "street": fake.street_address(),
                "city": fake.city(),
                "state": fake.state(),
                "zip_code": fake.zipcode(),
                "country": "USA"
            },
            "items": items,
            "total_amount": round(total_amount, 2),
            "created_at": order_date.isoformat(),
            "updated_at": order_date.isoformat()
        }
        
        self.orders.append(order)
        return order
    
    def generate_initial_data(self, num_orders=1000):
        """Generate historical data for Day 0 load"""
        orders = []
        current_date = self.start_date
        
        for _ in range(num_orders):
            order = self.generate_order(current_date)
            orders.append(order)
            current_date += timedelta(hours=random.randint(1, 4))
            
        return orders
    
    def generate_incremental_data(self, since_date, num_orders=50):
        """Generate new orders since a specific date"""
        orders = []
        current_date = since_date
        
        for _ in range(num_orders):
            current_date += timedelta(minutes=random.randint(5, 30))
            order = self.generate_order(current_date)
            orders.append(order)
            
        return orders

# Global generator instance
generator = EcommerceDataGenerator()
