"""Слой доступа к данным."""

from app.repositories.sellers import InMemorySellerRepository, Seller, SellerRepository

__all__ = ("InMemorySellerRepository", "Seller", "SellerRepository")
