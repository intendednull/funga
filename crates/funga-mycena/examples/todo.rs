use funga_mycena::{
    Align, ChildSlot, Component, TextEditCmd, TextSubmit, Theme, Ui, View, badge, button, column, divider, panel, row,
    spacer, text, text_input,
};
use funga_stroma::{Codec, Config, In, Key, Message, Out, Read, Setup, SetupError, State, To, Watch};

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
struct TodoItem {
    id: u32,
    title: String,
    done: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "todo/List@1")]
struct TodoList {
    next_id: u32,
    items: Vec<TodoItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "todo/AddTask@1", reply = ())]
pub(crate) struct AddTask(pub(crate) String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "todo/ToggleTask@1", reply = ())]
struct ToggleTask(u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "todo/ClearDone@1", reply = ())]
struct ClearDone;

// ---- Child component 1: reusable task entry (text field + Add button)

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "todo/Draft@1", key = Key)]
struct Draft {
    text: String,
    error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "todo/ClickAdd@1", key = Key, reply = ())]
struct ClickAdd;

pub(crate) struct TaskEntry {
    pub(crate) on_add: To<AddTask>,
}

fn on_draft_edit(m: In<TextEditCmd>, draft: &mut Draft) {
    draft.text = m.value.clone();
    draft.error = None;
}

fn submit_draft(raw: &str, draft: &mut Draft, on_add: To<AddTask>) {
    let title = raw.trim();
    if title.is_empty() {
        return;
    }
    match on_add.try_send(AddTask(title.to_owned())) {
        Ok(()) => {
            // Only clear if the user has not already typed a newer edit.
            if draft.text == raw {
                draft.text.clear();
            }
            draft.error = None;
        }
        Err(_) => {
            // Keep the draft retryable without overwriting a newer edit.
            if draft.text.is_empty() {
                draft.text = raw.to_owned();
            }
            draft.error = Some("Could not add task; try again.".to_owned());
        }
    }
}

fn on_draft_submit(m: In<TextSubmit>, draft: &mut Draft, on_add: To<AddTask>) {
    submit_draft(&m.value, draft, on_add);
}

fn on_click_add(_: In<ClickAdd>, draft: &mut Draft, on_add: To<AddTask>) {
    let raw = draft.text.clone();
    submit_draft(&raw, draft, on_add);
}

fn task_entry_view(
    draft: Watch<Draft>,
    theme: Watch<Theme>,
    edit: To<TextEditCmd>,
    submit: To<TextSubmit>,
    click_add: To<ClickAdd>,
) -> Out<View> {
    let t = *theme.value();
    let input = panel(
        text_input("todo-input", &draft.text)
            .placeholder("Add a task...")
            .on_edit(edit)
            .on_submit(submit)
            .bg(t.panel)
            .color(t.fg)
            .border(1, t.border),
    )
    .padding(0.0)
    .grow(1.0);
    let entry_row = row([input, button("Add").sends(click_add, ClickAdd)])
        .gap(8)
        .align(Align::Center);
    match &draft.error {
        Some(msg) => Out(column([entry_row, text(msg).size(12).color(t.warning)]).gap(4)),
        None => Out(entry_row),
    }
}

impl Component for TaskEntry {
    type Face = ();

    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let draft = ui.state::<Draft>(s);
        let edit = ui.message::<TextEditCmd>(s);
        let submit = ui.message::<TextSubmit>(s);
        let click_add = ui.message::<ClickAdd>(s);
        s.group(draft)
            .on(edit, on_draft_edit)
            .on_with(submit, on_draft_submit, (self.on_add,))
            .on_with(click_add, on_click_add, (self.on_add,));
        ui.view(
            task_entry_view,
            (draft.read_only(), ui.theme(), edit, submit, click_add),
            s,
        );
        Ok(())
    }
}

// ---- Child component 2: mounted twice ("open" and "done") without colliding

#[derive(Clone)]
struct SummaryCfg {
    label: String,
    count_done: bool,
    on_clear: Option<To<ClearDone>>,
}

struct SummaryBadge {
    cfg: SummaryCfg,
    list: Read<TodoList>,
}

fn summary_view(list: Watch<TodoList>, theme: Watch<Theme>, cfg: Config<SummaryCfg>) -> Out<View> {
    let t = *theme.value();
    let n = list.items.iter().filter(|item| item.done == cfg.count_done).count();
    let mut items = vec![badge(format!("{}: {n}", cfg.label)).bg(t.panel).color(t.fg)];
    if let Some(clear) = cfg.on_clear
        && n > 0
    {
        items.push(button("Clear done").sends(clear, ClearDone));
    }
    Out(row(items).gap(8).align(Align::Center))
}

impl Component for SummaryBadge {
    type Face = ();

    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        ui.view(summary_view, (self.list, ui.theme(), self.cfg), s);
        Ok(())
    }
}

// ---- Parent component: TodoApp

pub struct TodoApp;

fn on_add_task(m: In<AddTask>, list: &mut TodoList) {
    let id = list.next_id;
    list.next_id = list.next_id.saturating_add(1);
    list.items.push(TodoItem {
        id,
        title: m.0.clone(),
        done: false,
    });
}

fn on_toggle_task(m: In<ToggleTask>, list: &mut TodoList) {
    if let Some(item) = list.items.iter_mut().find(|it| it.id == m.0) {
        item.done = !item.done;
    }
}

fn on_clear_done(_: In<ClearDone>, list: &mut TodoList) {
    list.items.retain(|it| !it.done);
}

#[derive(Clone)]
struct TodoChildren {
    entry: ChildSlot,
    open_badge: ChildSlot,
    done_badge: ChildSlot,
}

fn todo_view(
    list: Watch<TodoList>,
    theme: Watch<Theme>,
    toggle: To<ToggleTask>,
    children: Config<TodoChildren>,
) -> Out<View> {
    let t = *theme.value();
    let rows: Vec<View> = if list.items.is_empty() {
        vec![panel(text("No tasks yet.").color(t.muted)).padding(8.0)]
    } else {
        list.items
            .iter()
            .map(|item| {
                let mark = if item.done { "[x]" } else { "[ ]" };
                let label = format!("{mark} {}", item.title);
                let color = if item.done { t.muted } else { t.fg };
                panel(text(label).color(color))
                    .id(format!("task-{}", item.id))
                    .padding((10.0, 8.0))
                    .radius(6.0)
                    .bg(t.surface)
                    .border(1, t.border)
                    .sends(toggle, ToggleTask(item.id))
            })
            .collect()
    };

    Out(column([
        row([
            text("Todo").size(24).bold().color(t.fg),
            spacer(),
            children.open_badge.view(),
            children.done_badge.view(),
        ])
        .gap(8)
        .align(Align::Center),
        children.entry.view(),
        divider().color(t.divider),
        column(rows).gap(8).grow(1.0),
    ])
    .gap(14)
    .padding(20.0)
    .grow(1.0)
    .bg(t.bg))
}

impl Component for TodoApp {
    type Face = ();

    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let list = ui.state::<TodoList>(s);
        let add = ui.message::<AddTask>(s);
        let toggle = ui.message::<ToggleTask>(s);
        let clear = ui.message::<ClearDone>(s);
        s.group(list)
            .on(add, on_add_task)
            .on(toggle, on_toggle_task)
            .on(clear, on_clear_done);

        let entry = ui.mount(TaskEntry { on_add: add }, "entry", s)?;
        let open_badge = ui.mount(
            SummaryBadge {
                cfg: SummaryCfg {
                    label: "Open".to_owned(),
                    count_done: false,
                    on_clear: None,
                },
                list: list.read_only(),
            },
            "open",
            s,
        )?;
        let done_badge = ui.mount(
            SummaryBadge {
                cfg: SummaryCfg {
                    label: "Done".to_owned(),
                    count_done: true,
                    on_clear: Some(clear),
                },
                list: list.read_only(),
            },
            "done",
            s,
        )?;

        let children = TodoChildren {
            entry: entry.slot,
            open_badge: open_badge.slot,
            done_badge: done_badge.slot,
        };
        ui.view(todo_view, (list.read_only(), ui.theme(), toggle, children), s);
        Ok(())
    }
}

#[cfg(feature = "window")]
#[allow(dead_code)]
fn main() -> Result<(), funga_mycena::WindowError> {
    funga_mycena::window("Todo").size(480, 560).run(TodoApp)
}
