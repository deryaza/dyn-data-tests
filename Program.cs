using static System.Console;
using static System.String;
using System.Collections.ObjectModel;
using System.Reactive.Disposables;
using System.Reactive.Linq;
using Asd;
using DynamicData;
using DynamicData.Aggregation;
using DynamicData.Binding;
using ReactiveUI;

Test4.Do();

class Test4
{
    static A aa;
    static B bb;

    static WeakReference<A> Setup()
    {
        A a = new();
        B b = bb = new(a.WhenAnyValue(a => a.Val));
        return new WeakReference<A>(a);
    }

    public static void Do()
    {
        var wr = Setup();

        Observable.Interval(TimeSpan.FromSeconds(1))
            .Subscribe(_ =>
                    {
                        if (wr.TryGetTarget(out var asd))
                        {
                            WriteLine("Wrote" + asd.Val++);
                        }
                    });

        while (true)
        {
            Thread.Sleep(200);
            GC.Collect();
        }
    }

    class A : ReactiveObject
    {
        public int Val { get; set => this.RaiseAndSetIfChanged(ref field, value); }

        ~A()
        {
            WriteLine("A DIES");
        }
    }

    class B : ReactiveObject
    {
        public B(IObservable<int> aVal)
        {
            aVal.Subscribe(x =>
            {
                Val2 = x;
                WriteLine(x);
            });
        }

        public int Val2 { get; set => this.RaiseAndSetIfChanged(ref field, value); }

        ~B()
        {
            WriteLine("B DIES");
        }
    }
}
class Test3
{
    public static void Do()
    {
        ObservableCollection<Item> i = [];

        bool toggle = false;

        i.Add(new(0, Observable.Return(true)));
        i.Add(new(1, Observable.Return(true)));
        i.Add(new(2, Observable.Interval(TimeSpan.FromSeconds(1)).Select(_ => toggle = !toggle).StartWith(true)));
        i.Add(new(3, Observable.Return(true)));

        int qwe = 0;
        i.ToObservableChangeSet()
            .AutoRefresh(x => x.IsVisible)
            .Filter(x => x.IsVisible)
            .Sort(Comparer<Item>.Create((x, y) =>
            {
                var res = i.IndexOf(x).CompareTo(i.IndexOf(y));
                WriteLine("Updated: " + qwe++);
                return res;
            }))
            .QueryWhenChanged(x =>
                    {
                        WriteLine(Join(", ", x.Select(x => x.Idx)));
                        return x;
                    })
        .Subscribe();

        Thread.Sleep(4000);

        i.Insert(0, new(4, Observable.Return(true)));

        Thread.Sleep(4000);

        i.RemoveAt(4);

        Thread.Sleep(4000);

        i.Insert(4, new(5, Observable.Return(true)));

        Read();

    }

    class Indexed : ReactiveObject
    {
        public Item X { get; set; }
        public int IDX { get; set; }
    }

    class Item : ReactiveObject
    {
        private bool isVisible;

        public Item(int idx, IObservable<bool> h)
        {
            h.Subscribe(x => IsVisible = x);
            Idx = idx;
        }

        public bool IsVisible { get => isVisible; set => this.RaiseAndSetIfChanged(ref isVisible, value); }
        public int Idx { get; }
    }
}

class Test2()
{
    public static void Do()
    {
        ObservableCollection<GroupingSumTest> a = new();
        for (int i = 0; i < 10; i++)
        {
            a.Add(new GroupingSumTest()
            {
                Int1 = Random.Shared.Next(1, 100),
                Int2 = Random.Shared.Next(1, 100),
                Int3 = i
            });
        }

        a.ToObservableChangeSet()
            .AutoRefresh(x => x.Int1)
            .AutoRefresh(x => x.Int2)
            .Transform(x => x.Int1 - x.Int2, transformOnRefresh: true)
            .Sum(x => x)
            .Subscribe(x => Console.WriteLine(x));
        Console.WriteLine("Start changing");
        foreach (var b in a)
        {
            var old = b.Int1;
            b.Int1 = Random.Shared.Next(1, 100);
        }
        Console.WriteLine("done changing");
        Console.WriteLine("Start changing");
        foreach (var b in a)
        {
            var old = b.Int1;
            b.Int2 = Random.Shared.Next(1, 100);
        }
        Console.WriteLine("done changing");

        Thread.Sleep(1000);
    }
}

class Test
{
    public static void Do()
    {
        Obj o = new();
        o.S.Add("A");
        o.S.Add("B");
        o.Activator.Activate();
        o.S.Add("C");
        o.S.Add("D");
        o.Activator.Deactivate();
        o.S.Clear();
        o.S.Add("E");
        o.Activator.Activate();
    }
}

class Obj : ReactiveObject, IActivatableViewModel
{
    public readonly SourceList<string> S = new();
    public Obj()
    {
        this.WhenActivated(d =>
                {
                    S.Connect()
                    .OnItemAdded(x => Console.WriteLine($"Add: {x}"))
                    .OnItemRemoved(x => Console.WriteLine($"Remove: {x}"))
                    .Subscribe()
                    .DisposeWith(d);
                });
    }
    public ViewModelActivator Activator { get; } = new();
}
