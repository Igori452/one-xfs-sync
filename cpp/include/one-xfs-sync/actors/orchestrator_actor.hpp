#include "one-xfs-sync/actor/actor.hpp"


class orchestrator_actor : public actor 
{

};

class supervised_actor : public actor 
{
    private:
        void on_reset();

    protected:
        actor_ref_t orchestrator_;

        enum class state_t { RUNNING, FAILED };
        state_t state_ { state_t::RUNNING };

        virtual void on_cleanup() noexcept = 0;
        virtual void on_init() = 0;

        template <typename Func>
        void safe_execute(Func&& func);

        void handle_system_message(const message& msg);

    public:
        supervised_actor() = delete;
        explicit supervised_actor(actor_ref_t orchestrator);
};

template <typename Func>
void supervised_actor::safe_execute(Func&& func)
{
    if (state_ == state_t::FAILED) return;

    auto handle_error {[this](const message& msg){
        state_ = state_t::FAILED;
        on_cleanup();
    }};

    try
    {
        func();
    }
    catch(const std::exception& ex)
    {
        //handle_error();
    }
    catch(...)
    {
        //handle_error();
    }
}