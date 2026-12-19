from fastapi import FastAPI

from routers.analytics import router as analytics_router

from fastapi.middleware.cors import CORSMiddleware


app = FastAPI(
    title="Stream Commerce Analytics API",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://127.0.0.1:5173",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(analytics_router)


@app.get("/")
def root():
    return {
        "service": "Stream Commerce Analytics API",
        "status": "running",
    }