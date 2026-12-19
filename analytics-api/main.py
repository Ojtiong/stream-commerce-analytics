from fastapi import FastAPI

from routers.analytics import router as analytics_router


app = FastAPI(
    title="Stream Commerce Analytics API",
    version="1.0.0",
)


app.include_router(analytics_router)


@app.get("/")
def root():
    return {
        "service": "Stream Commerce Analytics API",
        "status": "running",
    }