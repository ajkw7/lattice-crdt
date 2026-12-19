import { useState, type FormEvent } from 'react';
import type { TaskView } from '../../shared/crdt/workspace-crdt.js';
import type { TaskPriority } from '../../shared/protocol/types.js';

interface TaskBoardProps {
  tasks: TaskView[];
  onAddTask: (title: string, priority: TaskPriority) => void;
  onToggleDone: (taskId: string, done: boolean) => void;
  onUpdateTitle: (taskId: string, title: string) => void;
  onCyclePriority: (taskId: string, current: TaskPriority) => void;
  onDeleteTask: (taskId: string) => void;
}

const NEXT_PRIORITY: Record<TaskPriority, TaskPriority> = {
  low: 'medium',
  medium: 'high',
  high: 'low'
};

export function TaskBoard({
  tasks,
  onAddTask,
  onToggleDone,
  onUpdateTitle,
  onCyclePriority,
  onDeleteTask
}: TaskBoardProps) {
  const [title, setTitle] = useState('');
  const [priority, setPriority] = useState<TaskPriority>('medium');

  const doneCount = tasks.filter((t) => t.done).length;

  const handleSubmit = (e: FormEvent) => {
    e.preventDefault();
    const trimmed = title.trim();
    if (!trimmed) return;
    onAddTask(trimmed, priority);
    setTitle('');
  };

  return (
    <section className="task-board">
      <div className="task-header">
        <h3>Collaborative Checklist</h3>
        <span className="task-count">
          {doneCount}/{tasks.length} done
        </span>
      </div>

      <form className="task-add-form" onSubmit={handleSubmit}>
        <input
          className="task-add-input"
          placeholder="Add a shared task…"
          value={title}
          onChange={(e) => setTitle(e.target.value)}
        />
        <select
          className="task-priority-select"
          value={priority}
          onChange={(e) => setPriority(e.target.value as TaskPriority)}
          aria-label="Task priority"
        >
          <option value="low">Low</option>
          <option value="medium">Medium</option>
          <option value="high">High</option>
        </select>
        <button type="submit" className="toolbar-btn">
          Add
        </button>
      </form>

      {tasks.length > 0 && (
        <div className="task-list">
          {tasks.map((task) => (
            <div key={task.id} className={`task-row ${task.done ? 'done' : ''}`}>
              <input
                type="checkbox"
                checked={task.done}
                onChange={(e) => onToggleDone(task.id, e.target.checked)}
                aria-label={`Mark ${task.title} done`}
              />
              <input
                className="task-title-input"
                value={task.title}
                onChange={(e) => onUpdateTitle(task.id, e.target.value)}
                aria-label="Task title"
              />
              <button
                type="button"
                className={`priority-badge ${task.priority}`}
                title="Click to cycle priority"
                onClick={() => onCyclePriority(task.id, NEXT_PRIORITY[task.priority])}
              >
                {task.priority}
              </button>
              <button
                type="button"
                className="doc-delete-btn"
                style={{ opacity: 1 }}
                title="Delete task"
                onClick={() => onDeleteTask(task.id)}
              >
                ×
              </button>
            </div>
          ))}
        </div>
      )}
    </section>
  );
}
