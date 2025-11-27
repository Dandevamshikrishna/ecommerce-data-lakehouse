from fastapi import FastAPI, Query, HTTPException
from datetime import datetime
from typing import Optional
from data_generator import generator

app = FastAPI(title="E-commerce Data API", version="1.0.0")

@app.get("/health")
async def health_check():
    return {"status": "healthy", "timestamp": datetime.now().isoformat()}

@app.get("/api/orders/full")
async def get_full_orders(limit: int = Query(1000, ge=1, le=10000)):
    """
    Full data extraction endpoint - Day 0 load
    Returns all historical orders
    """
    orders = generator.generate_initial_data(num_orders=limit)
    return {
        "status": "success",
        "load_type": "full",
        "total_records": len(orders),
        "extraction_time": datetime.now().isoformat(),
        "data": orders
    }

@app.get("/api/orders/incremental")
async def get_incremental_orders(
    since: Optional[str] = Query(None, description="ISO format datetime"),
    limit: int = Query(100, ge=1, le=1000)
):
    """
    Incremental data extraction endpoint
    Returns orders created/updated since the specified timestamp
    """
    if since:
        try:
            since_date = datetime.fromisoformat(since.replace('Z', '+00:00'))
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid datetime format. Use ISO format.")
    else:
        since_date = datetime.now()
    
    orders = generator.generate_incremental_data(since_date, num_orders=limit)
    
    return {
        "status": "success",
        "load_type": "incremental",
        "since": since_date.isoformat(),
        "total_records": len(orders),
        "extraction_time": datetime.now().isoformat(),
        "data": orders
    }

@app.get("/api/orders/{order_id}")
async def get_order_by_id(order_id: int):
    """Get a specific order by ID"""
    orders = [o for o in generator.orders if o["order_id"] == order_id]
    if not orders:
        raise HTTPException(status_code=404, detail="Order not found")
    return orders[0]

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
