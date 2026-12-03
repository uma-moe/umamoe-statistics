import ast
import pathlib
import unittest


class SkillAggregationPolicyTests(unittest.TestCase):
 def setUp(self):
  path=pathlib.Path(__file__).resolve().parent.parent/'aggregate_skills.py'
  tree=ast.parse(path.read_text())
  nodes=[]
  for node in tree.body:
   if isinstance(node,ast.Assign) and any(isinstance(target,ast.Name) and target.id=='EXCLUDED_RUNNER_SKILLS' for target in node.targets):nodes.append(node)
   if isinstance(node,ast.FunctionDef) and node.name=='include_runner_in_skill_aggregates':nodes.append(node)
  self.env={};exec(compile(ast.Module(body=nodes,type_ignores=[]),str(path),'exec'),self.env)

 def test_targeted_skills_exclude_the_entire_runner(self):
  include=self.env['include_runner_in_skill_aggregates']
  self.assertFalse(include((110071,200001)))
  self.assertFalse(include((200001,910071)))
  self.assertFalse(include((110071,910071)))

 def test_unrelated_skills_remain_in_skill_aggregates(self):
  include=self.env['include_runner_in_skill_aggregates']
  self.assertTrue(include(()))
  self.assertTrue(include((202051,200001,900251)))


if __name__=='__main__':unittest.main()
