## 方案概要

我读了仓库并检索了 KB，结论如下：

- 需要新增接口 `ListContractArchive`
- 复用已有分页工具

下面给出最终方案：

```json
{
  "summary": "新增分页查询接口 ListContractArchive",
  "task_kind": "bff_api",
  "analysis": {
    "requirement": "BFF 层需要支持按名称前缀分页查询合同归档",
    "scope_in": ["新增 BFF API"],
    "scope_out": ["修改 Base 层"],
    "impact": ["BFF 路由新增一个 POST 接口"]
  },
  "files_to_change": [
    {
      "path": "bff/internal/logic/contract_archive/list_logic.go",
      "op": "create",
      "reason": "分页查询业务逻辑",
      "est_loc": 70
    }
  ],
  "test_strategy": {
    "unit": ["TestListContractArchive_Pagination"],
    "cmd": "make test"
  },
  "risks": ["分页参数越界"],
  "rollback": "revert MR",
  "acceptance": ["make test 通过"],
  "questions_for_reviewer": [],
  "estimated_tokens": { "plan": 8000, "apply": 20000 }
}
```
