from clixify.client import ClickUpClient
from clixify.team import Team
from clixify.task import Task
from clixify.list import List
from clixify.utils.exceptions import ClixifyException
import re

# This Code is a one time run to link relationship fields in 

client = ClickUpClient()
team = Team(client).get_workspace('Jubari Travel')
lst = List(client, list_id="901807270333")
tasks = lst.list_tasks(get_all=True)

for task in tasks:
    try:
        output_string = re.sub(r"^(CUS)(\d+)$", r"\1-\2", task.name)
        task_to_link = Task.get_by_id(client, output_string, custom_id=True, team_id=team.id)
        task.add_relationship_link(task_to_link.id, field_name="Customers List", team_id=team.id)
    except ClixifyException as e:
        print(e)
        continue