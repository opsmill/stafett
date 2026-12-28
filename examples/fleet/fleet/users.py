"""Users and permissions of the application. They existed before Stafett and do not depend on it."""

from typing import Annotated

from fastapi import Depends, HTTPException, Request
from sqlalchemy.ext.asyncio import AsyncSession

from .database import User


async def get_session(request: Request) -> AsyncSession:
    """Return a database session that is closed after the request."""
    return request.state.session


Session = Annotated[AsyncSession, Depends(get_session)]


async def find_user(request: Request) -> User | None:
    """Return the signed-in user.

    This example trusts a cookie with the name of the user. A real application uses its own sign-in here.
    """
    name = request.cookies.get("user")
    return None if name is None else await request.state.session.get(User, name)


async def get_user(request: Request) -> User:
    """Return the signed-in user, or refuse the request."""
    user = await find_user(request)
    if user is None:
        raise HTTPException(401, "Sign in first")
    return user


CurrentUser = Annotated[User, Depends(get_user)]


def can_change(user: User, team: str) -> bool:
    """Return whether the user may change what belongs to a team."""
    return user.role == "admin" or (user.role == "operator" and user.team == team)


def can_view(user: User, team: str | None) -> bool:
    """Return whether the user may view what belongs to a team."""
    return user.role == "admin" or user.team == team
