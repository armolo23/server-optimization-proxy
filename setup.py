from setuptools import setup, find_packages

setup(
    name="server-optimization",
    version="0.1.0",
    packages=find_packages(where="src"),
    package_dir={"": "src"},
    install_requires=[
        "fastapi",
        "uvicorn",
        "httpx",
        "pydantic",
        "numpy",
        "requests",
    ],
    python_requires=">=3.10",
)
