import click

from redis_toolkit.observer import observe


@click.group()
def app():
    pass


app.add_command(observe)


if __name__ == "__main__":
    app()
